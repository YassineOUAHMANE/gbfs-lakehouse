"""Render docs/hourly_profile.png from the gold layer (run `make demo` first)."""

from __future__ import annotations

import sys
from pathlib import Path

import duckdb
import matplotlib.pyplot as plt

from gbfs_lakehouse.config import Settings

SQL = """
select split_part(s.station_name, ' ', 1) as kind,
       hour(h.hour_local) as hour,
       avg(h.avg_bikes_available / nullif(s.capacity, 0)) as fill
from gold.fct_station_availability_hourly h
join gold.dim_station s using (station_key)
where dayofweek(h.hour_local) between 1 and 5
group by all order by kind, hour
"""


def main() -> None:
    settings = Settings.from_env()
    with duckdb.connect(str(settings.warehouse_path), read_only=True) as con:
        rows = con.execute(SQL).fetchall()
    fig, ax = plt.subplots(figsize=(9, 4.2), dpi=150)
    colors = {"Residential": "#2a6fdb", "Business": "#e8710a", "Leisure": "#7a7a7a"}
    for kind, color in colors.items():
        pts = [(h, f) for k, h, f in rows if k == kind]
        if pts:
            ax.plot(*zip(*pts, strict=True), label=kind, color=color, linewidth=2.2)
    for start, end in ((7, 10), (17, 20)):
        ax.axvspan(start, end, color="#f2f2f2", zorder=0)
    ax.set(xlabel="Local hour (weekdays)", ylabel="Docks holding a bike", xlim=(0, 23), ylim=(0, 1))
    ax.set_xticks(range(0, 24, 2))
    ax.yaxis.set_major_formatter(lambda v, _: f"{v:.0%}")
    ax.set_title("Weekday fill rate by station type (synthetic demo data)", loc="left", fontsize=11)
    ax.spines[["top", "right"]].set_visible(False)
    ax.legend(frameon=False, loc="upper center", bbox_to_anchor=(0.5, -0.18), ncol=3)
    out = Path(sys.argv[1] if len(sys.argv) > 1 else "docs/hourly_profile.png")
    fig.tight_layout()
    fig.savefig(out)
    print(f"wrote {out}")


if __name__ == "__main__":
    main()
