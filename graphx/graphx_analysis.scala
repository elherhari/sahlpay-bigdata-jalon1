import org.apache.spark.graphx._
import org.apache.spark.rdd.RDD
import org.apache.spark.sql.functions._
import spark.implicits._

try {
    sc.setLogLevel("WARN")

    val base = sys.env.getOrElse(
        "GRAPH_BASE", "s3a://lake/graph"
    )

    val t0 = System.nanoTime()

    val eDF = spark.read.parquet(s"$base/edges")
        .filter($"relationship" === "TRANSFERS_TO")
        .cache()

    val idx: RDD[(String, Long)] = eDF
        .select($"src".as("id"))
        .union(eDF.select($"dst".as("id")))
        .distinct()
        .rdd
        .map(_.getString(0))
        .sortBy(id => id)
        .zipWithIndex()
        .cache()

    val vertices: RDD[(VertexId, String)] =
        idx.map { case (id, i) => (i, id) }.cache()

    val edges: RDD[Edge[Long]] = eDF.rdd
        .map(r => (
            r.getAs[String]("src"),
            (r.getAs[String]("dst"), r.getAs[Long]("n_tx"))
        ))
        .join(idx)
        .map { case (_, ((dst, n), srcId)) =>
            (dst, (srcId, n))
        }
        .join(idx)
        .map { case (_, ((srcId, n), dstId)) =>
            Edge(srcId, dstId, n)
        }

    val graph = Graph(vertices, edges).cache()

    val nv = graph.numVertices
    val ne = graph.numEdges

    println("\n========== SOUS-GRAPHE GRAPHX ==========")
    println(s"Sommets P2P : $nv")
    println(s"Aretes P2P : $ne")

    require(nv == 1033, "Nombre de sommets incorrect")
    require(ne == 633, "Nombre d'aretes incorrect")

    val tBuild = (System.nanoTime() - t0) / 1e9
    println(f"[TEMPS] Construction GraphX : $tBuild%.2f s")

    // 1. Calcul des degres
    val td0 = System.nanoTime()

    val degrees = graph.degrees.cache()
    val nDegrees = degrees.count()

    val tDeg = (System.nanoTime() - td0) / 1e9

    println("\n========== DEGRES GRAPHX ==========")
    println(s"Sommets avec degre : $nDegrees")
    println(f"[TEMPS] GraphX total degrees (calcul + materialisation): $tDeg%.2f s")

    val degDF = vertices.join(degrees)
        .map { case (_, (id, d)) => (id, d.toLong) }
        .toDF("id", "degree")

    degDF.write.mode("overwrite")
        .parquet(s"$base/graphx_degrees")

    println("[GRAPHX] Top 5 degres :")
    degDF.orderBy(desc("degree")).show(5, false)

    // 2. Composantes connexes
    val tc0 = System.nanoTime()

    val cc = graph.connectedComponents().vertices.cache()
    cc.count()

    val sizes = cc
        .map { case (_, c) => (c, 1L) }
        .reduceByKey(_ + _)
        .cache()

    val nComponents = sizes.count()
    val tCC = (System.nanoTime() - tc0) / 1e9

    println("\n========== COMPOSANTES CONNEXES ==========")
    println(s"Nombre de composantes : $nComponents")

    sizes.sortBy(-_._2).take(5).foreach {
        case (c, n) =>
            println(s"Composante $c : $n sommets")
    }

    println(f"[TEMPS] GraphX connectedComponents : $tCC%.2f s")

    // 3. PageRank
    val tp0 = System.nanoTime()

    val pr = graph.pageRank(0.0001).vertices.cache()
    pr.count()

    val tPR = (System.nanoTime() - tp0) / 1e9

    val prDF = vertices.join(pr)
        .map { case (_, (id, r)) => (id, r) }
        .toDF("id", "pagerank")

    prDF.write.mode("overwrite")
        .parquet(s"$base/graphx_pagerank")

    println("\n========== PAGERANK GRAPHX ==========")
    prDF.orderBy(desc("pagerank")).show(5, false)

    println(f"[TEMPS] GraphX PageRank : $tPR%.2f s")

    // 4. Validation
    val degreeSum = degDF
        .agg(sum("degree")).first().getLong(0)

    require(nDegrees == nv, "Degres manquants")
    require(degreeSum == 2L * ne, "Somme des degres incorrecte")
    require(prDF.count() == nv, "PageRank incomplet")

    val tTotal = (System.nanoTime() - t0) / 1e9

    println("\n========== VALIDATION GRAPHX ==========")
    println(s"Somme des degres : $degreeSum")
    println("Calcul des degres : OK")
    println("Composantes connexes : OK")
    println("PageRank : OK")
    println(f"[TEMPS] Execution totale : $tTotal%.2f s")
    println("RESULTAT GLOBAL : SUCCESS")

    spark.stop()
    sys.exit(0)

} catch {
    case scala.util.control.NonFatal(ex) =>
        ex.printStackTrace()
        println("RESULTAT GLOBAL : FAILED")
        spark.stop()
        sys.exit(1)
}
