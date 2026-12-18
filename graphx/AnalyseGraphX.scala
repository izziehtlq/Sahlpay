// =====================================================================================
// Partie 6 — Analyse du graphe des transferts SahlPay avec GraphX (API Scala / RDD)
//
// Entrée  : les tables de sommets et d'arêtes exportées en Parquet par le notebook
//           06_partie6_graphes.ipynb (les mêmes que celles chargées dans GraphFrames)
//             s3a://lake/silver/graph/vertices   (id, type, ...)
//             s3a://lake/silver/graph/edges      (src, dst, relationship, nb_transactions, montant_total_mad)
// Sortie  : s3a://lake/gold/graphx_wallet_metrics  (une ligne par compte : degrés, composante, PageRank)
//           results/partie6_graphx.json            (compteurs et temps d'exécution)
//
// Lancement (Scala 2.12 et GraphX sont fournis par la distribution Spark 3.5 de l'image) :
//
//   docker compose exec jupyter spark-shell --master spark://spark-master:7077 \
//       --conf spark.driver.host=jupyter -i graphx/AnalyseGraphX.scala
// =====================================================================================
import org.apache.spark.graphx._
import org.apache.spark.rdd.RDD
import org.apache.spark.sql.functions._
import spark.implicits._

val GRAPHE = sys.env.getOrElse("SAHLPAY_GRAPHE", "s3a://lake/silver/graph")
val SORTIE = sys.env.getOrElse("SAHLPAY_GRAPHX_SORTIE", "s3a://lake/gold/graphx_wallet_metrics")
val BILAN  = sys.env.getOrElse("SAHLPAY_GRAPHX_BILAN", "/opt/workspace/results/partie6_graphx.json")

val durees = scala.collection.mutable.LinkedHashMap[String, Double]()
def chrono[T](libelle: String)(bloc: => T): T = {
  val t0 = System.nanoTime(); val resultat = bloc
  val secondes = (System.nanoTime() - t0) / 1e9
  durees(libelle) = secondes
  println(f"[durée] $libelle%-28s $secondes%7.2f s")
  resultat
}

// ---------------------------------------------------------------- 1. Chargement des tables
val sommets = spark.read.parquet(s"$GRAPHE/vertices")
val aretes  = spark.read.parquet(s"$GRAPHE/edges")

// ---------------------------------------------------------------- 2. VertexId numérique unique (Long)
// GraphX identifie un sommet par un Long. On numérote les identifiants métier (W-…, D-…, M-…)
// dans l'ordre alphabétique : la numérotation est unique, et identique d'une exécution à l'autre.
val ids = sommets.select("id").as[String].rdd.sortBy(identity).zipWithIndex().toDF("id", "vid").cache()

val sommetsRDD: RDD[(VertexId, (String, String))] = (
  sommets.join(ids, "id").select("vid", "id", "type").rdd
    .map(l => (l.getLong(0), (l.getString(1), l.getString(2)))).coalesce(4))

val aretesRDD: RDD[Edge[(String, Long, Double)]] = (
  aretes
    .join(ids.select($"id".as("src"), $"vid".as("src_vid")), "src")
    .join(ids.select($"id".as("dst"), $"vid".as("dst_vid")), "dst")
    .select($"src_vid", $"dst_vid", $"relationship", $"nb_transactions".cast("long"),
            coalesce($"montant_total_mad".cast("double"), lit(0.0))).rdd
    .map(l => Edge(l.getLong(0), l.getLong(1), (l.getString(2), l.getLong(3), l.getDouble(4)))).coalesce(4))

// ---------------------------------------------------------------- 3. Graph(verticesRDD, edgesRDD)
val graphe = Graph(sommetsRDD, aretesRDD).cache()
val nbSommets = graphe.numVertices
val nbAretes  = graphe.numEdges
println(s"\nGraphe complet : $nbSommets sommets, $nbAretes arêtes")
println("Sommets par type  : " + graphe.vertices.map(_._2._2).countByValue().toSeq.sorted.mkString(", "))
println("Arêtes par relation : " + graphe.edges.map(_.attr._1).countByValue().toSeq.sorted.mkString(", "))

// ---------------------------------------------------------------- 4. Graphe des transferts (compte -> compte)
val transferts = graphe.subgraph(
  epred = triplet => triplet.attr._1 == "TRANSFERS_TO",
  vpred = (_, attribut) => attribut._2 == "wallet"
).cache()
val nbComptes   = transferts.numVertices
val nbTransferts = transferts.numEdges
println(s"Graphe des transferts : $nbComptes comptes, $nbTransferts arêtes TRANSFERS_TO\n")

// degrees : nombre d'arêtes incidentes ; inDegrees / outDegrees : expéditeurs / destinataires distincts
val degres = chrono("degrees") { val d = transferts.degrees.cache(); d.count(); d }
val entrants = chrono("inDegrees") { val d = transferts.inDegrees.cache(); d.count(); d }
val sortants = chrono("outDegrees") { val d = transferts.outDegrees.cache(); d.count(); d }

// connectedComponents : chaque compte reçoit le plus petit VertexId de sa composante (Pregel)
val composantes = chrono("connectedComponents") {
  val c = transferts.connectedComponents().vertices.cache(); c.count(); c
}

// pageRank : importance d'un compte selon les virements qu'il reçoit (itère jusqu'à la tolérance)
val pagerank = chrono("pageRank(tol=1e-4)") {
  val p = transferts.pageRank(0.0001).vertices.cache(); p.count(); p
}

// ---------------------------------------------------------------- 5. Une ligne par compte
val base = transferts.vertices.map { case (vid, (id, _)) => (vid, id) }.toDF("vid", "id")
def entiers(rdd: RDD[(VertexId, Int)], nom: String) = rdd.map { case (vid, v) => (vid, v.toLong) }.toDF("vid", nom)
def longs(rdd: RDD[(VertexId, VertexId)], nom: String) = rdd.map { case (vid, v) => (vid, v) }.toDF("vid", nom)
def reels(rdd: RDD[(VertexId, Double)], nom: String) = rdd.map { case (vid, v) => (vid, v) }.toDF("vid", nom)

val metriques = (base
  .join(entiers(entrants, "in_degree"), Seq("vid"), "left")
  .join(entiers(sortants, "out_degree"), Seq("vid"), "left")
  .join(entiers(degres, "degree"), Seq("vid"), "left")
  .join(longs(composantes, "component"), Seq("vid"), "left")
  .join(reels(pagerank, "pagerank"), Seq("vid"), "left")
  .na.fill(0L, Seq("in_degree", "out_degree", "degree")))
val tailles = metriques.groupBy("component").agg(count(lit(1)).as("component_size"))
val resultat = (metriques.join(tailles, "component")
  .select("id", "vid", "in_degree", "out_degree", "degree", "component", "component_size", "pagerank")
  .cache())

chrono("écriture Parquet") { resultat.coalesce(1).write.mode("overwrite").parquet(SORTIE) }

// ---------------------------------------------------------------- 6. Résultats
println("\nTop 10 des comptes par degré entrant (expéditeurs distincts) :")
resultat.orderBy(desc("in_degree"), desc("pagerank")).select("id", "in_degree", "out_degree", "degree", "pagerank").show(10, false)

println("Top 10 des comptes par PageRank :")
resultat.orderBy(desc("pagerank")).select("id", "pagerank", "in_degree", "out_degree", "component_size").show(10, false)

println("Composantes connexes du graphe des transferts (taille -> nombre de composantes) :")
val distribution = tailles.groupBy("component_size").agg(count(lit(1)).as("nb_composantes")).orderBy(desc("component_size"))
distribution.show(12, false)

val nbComposantes = tailles.count()
val plusGrande = tailles.agg(max("component_size")).first().getLong(0)
val isoles = resultat.filter($"degree" === 0).count()
val sommePagerank = resultat.agg(sum("pagerank")).first().getDouble(0)
println(f"$nbComposantes composantes, la plus grande regroupe $plusGrande comptes ; $isoles comptes sans transfert ; somme des PageRank = $sommePagerank%.2f")

val dureesJson = durees.map { case (k, v) => "\"" + k + "\": " + "%.3f".formatLocal(java.util.Locale.ROOT, v) }.mkString(", ")
val json = s"""{
  "spark": "${spark.version}",
  "scala": "${scala.util.Properties.versionNumberString}",
  "master": "${sc.master}",
  "sommets": $nbSommets,
  "aretes": $nbAretes,
  "comptes_graphe_transferts": $nbComptes,
  "aretes_transferts": $nbTransferts,
  "composantes_connexes": $nbComposantes,
  "plus_grande_composante": $plusGrande,
  "comptes_sans_transfert": $isoles,
  "durees_s": {$dureesJson}
}
"""
java.nio.file.Files.write(java.nio.file.Paths.get(BILAN), json.getBytes("UTF-8"))
println(s"\nMétriques écrites dans $SORTIE ; bilan dans $BILAN")
System.exit(0)
