from common import *
from graphframes import GraphFrame

spark = get_spark("SahlPay-GraphFrames-Test", extra=[GRAPHFRAMES_PKG])
spark.sparkContext.setLogLevel("WARN")

try:
    spark.sparkContext.setCheckpointDir(
        f"{LAKE}/checkpoints/graphframes_test"
    )

    v = spark.createDataFrame(
        [("A",), ("B",), ("C",)], ["id"]
    )

    e = spark.createDataFrame(
        [("A", "B"), ("B", "C"), ("C", "A")],
        ["src", "dst"]
    )

    g = GraphFrame(v, e)

    print("\n========== TEST GRAPHFRAMES ==========")
    print("Spark :", spark.version)
    print("JAR :", GRAPHFRAMES_PKG)

    nv = g.vertices.count()
    ne = g.edges.count()

    print("Sommets :", nv)
    print("Aretes :", ne)

    print("\n========== DEGRES ==========")
    g.degrees.orderBy("id").show()

    nd = g.degrees.filter("degree = 2").count()

    print("\n========== MOTIF CIRCULAIRE ==========")
    cycles = g.find(
        "(a)-[]->(b); (b)-[]->(c); (c)-[]->(a)"
    ).filter("a.id < b.id AND a.id < c.id AND b.id != c.id")

    cycles.select("a.id", "b.id", "c.id").show()
    nc = cycles.count()

    print("\n========== COMPOSANTES CONNEXES ==========")
    cc = g.connectedComponents()
    cc.show()
    ncc = cc.select("component").distinct().count()

    print("\n========== VALIDATION FINALE ==========")

    assert nv == 3
    assert ne == 3
    assert nd == 3
    assert nc == 1
    assert ncc == 1

    print("Construction du graphe : OK")
    print("Degrees : OK")
    print("Motifs find() : OK")
    print("ConnectedComponents : OK")
    print("RESULTAT GLOBAL : SUCCESS")

finally:
    spark.stop()
