"""Genere le schema du pipeline (src/report/pipeline.png)."""
import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt
from matplotlib.patches import FancyBboxPatch

fig, ax = plt.subplots(figsize=(10, 3.2), dpi=150)
ax.set_xlim(0, 100); ax.set_ylim(0, 32); ax.axis("off")

def box(x, y, w, h, txt, fc):
    ax.add_patch(FancyBboxPatch((x, y), w, h, boxstyle="round,pad=0.4", fc=fc, ec="#333", lw=1))
    ax.text(x + w / 2, y + h / 2, txt, ha="center", va="center", fontsize=7.5)

def arrow(x1, y1, x2, y2, txt=""):
    ax.annotate("", (x2, y2), (x1, y1), arrowprops=dict(arrowstyle="->", lw=1.2))
    if txt:
        ax.text((x1 + x2) / 2, (y1 + y2) / 2 + 1.2, txt, ha="center", fontsize=6.5, color="#444")

box(1, 20, 13, 8, "API USGS FDSN\n12 requetes\n(1 par mois)", "#eee")
box(19, 20, 15, 8, "01_ingest.py\nPython + boto3\nsha256, manifest", "#dbe8f6")
box(39, 20, 17, 8, "S3 Onyxia  raw/\n12 CSV month=MM\n4,81 Mo", "#f6efd5")
box(61, 20, 19, 8, "02_spark_pipeline.py\nPySpark 4.3\nexecutors = pods k8s", "#dbe8f6")
box(84, 20, 15, 8, "S3  processed/\nParquet\nevents_clean,\nregion_stats, gr_*", "#f6efd5")
box(61, 3, 19, 8, "03_verify.py\nDuckDB (sans Spark)\n+ API USGS", "#e2f2dc")
box(84, 3, 15, 8, "processed/\nverification/\nrapport PASS/FAIL", "#f6efd5")
box(33, 3, 22, 8, "04_benchmark.py\npandas / DuckDB / Spark\nx1, x10, x100", "#eee")
box(1, 3, 26, 8, "Orchestration : run_all.sh\n(service vscode-pyspark)\nou Jobs k8s (k8s/*.yaml)", "#eee")

arrow(14.5, 24, 18.5, 24, "HTTP")
arrow(34.5, 24, 38.5, 24, "PUT")
arrow(56.5, 24, 60.5, 24, "s3a://")
arrow(80.5, 24, 83.5, 24, "write")
arrow(47, 19.5, 64, 11.5, "relit le brut")
arrow(91, 19.5, 77, 11.5, "compare")
arrow(80.5, 7, 83.5, 7)
arrow(47, 19.5, 44, 11.5)
plt.tight_layout()
plt.savefig("src/report/pipeline.png", bbox_inches="tight")
print("ok")
