"""Live Tkinter + Matplotlib Dashboard for TCP RTT Monitor results.csv."""
import argparse
import csv
import math
import tkinter as tk
from tkinter import ttk
from typing import Dict, List, Optional
from server import CSV_COLUMNS
try:
    from matplotlib.backends.backend_tkagg import FigureCanvasTkAgg
    from matplotlib.figure import Figure
    HAS_MPL = True
except ImportError:
    HAS_MPL = False
def parse_float(val: Optional[str]) -> Optional[float]:
    if val is None or val.strip().lower() in ("", "null"):
        return None
    try:
        number = float(val)
        return number if math.isfinite(number) and number >= 0 else None
    except ValueError:
        return None
def draw_metric(ax, labels, values, title):
    """Missing samples are explicitly N/A, rather than zero-height RTT bars."""
    positions = list(range(len(labels)))
    ax.bar([i for i in positions if values[i] is not None],
           [v for v in values if v is not None])
    for i, value in enumerate(values):
        if value is None:
            ax.annotate("N/A", (i, 0), xytext=(0, 3), textcoords="offset points",
                        ha="center", fontsize=8)
    ax.set_xticks(positions)
    ax.set_xticklabels(labels, rotation=35, ha="right", fontsize=8)
    ax.set_title(title)
    ax.set_ylim(bottom=0)
    if "%" in title and all(v is None or v == 0 for v in values):
        ax.set_ylim(0, 100)
        if any(v is not None for v in values):
            ax.text(0.5, 0.5, "All recorded rates: 0%", transform=ax.transAxes,
                    ha="center", va="center", fontsize=9)
    ax.grid(axis="y", alpha=0.25)


class MonitorDashboard:
    def __init__(self, root: tk.Tk, csv_path: str, refresh_ms: int = 2000) -> None:
        if refresh_ms < 1:
            raise ValueError("refresh interval must be positive.")
        self.root = root
        self.csv_path = csv_path
        self.refresh_ms = refresh_ms
        self.root.title("TCP RTT Monitor - Dashboard")
        self.root.geometry("1150x740")
        self.rows: List[Dict[str, str]] = []
        self.cached_rows: List[Dict[str, str]] = []
        self.sort_by_avg_rtt = False
        top_bar = ttk.Frame(root, padding=8)
        top_bar.pack(fill=tk.X)
        ttk.Label(top_bar, text="Filter client_id:").pack(side=tk.LEFT)
        self.filter_var = tk.StringVar()
        filter_entry = ttk.Entry(top_bar, textvariable=self.filter_var, width=20)
        filter_entry.pack(side=tk.LEFT, padx=6)
        ttk.Button(top_bar, text="Apply / Refresh", command=self.refresh).pack(side=tk.LEFT, padx=4)
        ttk.Button(top_bar, text="Sort by Avg RTT", command=self.toggle_sort).pack(side=tk.LEFT, padx=4)
        self.summary_var = tk.StringVar(value="Mean session jitter: N/A")
        ttk.Label(top_bar, textvariable=self.summary_var).pack(side=tk.RIGHT, padx=8)
        table = ttk.Frame(root)
        table.pack(fill=tk.BOTH, padx=8, pady=4)
        self.tree = ttk.Treeview(table, columns=CSV_COLUMNS, show="headings", height=12)
        for col in CSV_COLUMNS:
            self.tree.heading(col, text=col)
            self.tree.column(col, width=260 if col == "session_id" else 140, minwidth=100, anchor=tk.CENTER, stretch=False)
        xbar = ttk.Scrollbar(table, orient="horizontal", command=self.tree.xview)
        ybar = ttk.Scrollbar(table, orient="vertical", command=self.tree.yview)
        self.tree.configure(xscrollcommand=xbar.set, yscrollcommand=ybar.set)
        self.tree.grid(row=0, column=0, sticky="nsew")
        xbar.grid(row=1, column=0, sticky="ew")
        ybar.grid(row=0, column=1, sticky="ns")
        table.columnconfigure(0, weight=1)
        table.rowconfigure(0, weight=1)
        self.status_var = tk.StringVar()
        ttk.Label(root, textvariable=self.status_var).pack(anchor=tk.W, padx=8)
        if HAS_MPL:
            self.fig = Figure(figsize=(10, 3.6), dpi=100)
            self.ax_rtt = self.fig.add_subplot(121)
            self.ax_loss = self.fig.add_subplot(122)
            canvas = FigureCanvasTkAgg(self.fig, master=root)
            canvas.get_tk_widget().pack(fill=tk.BOTH, expand=True, padx=8, pady=6)
            self.canvas = canvas
        else:
            self.canvas = None
            ttk.Label(root, text="Install matplotlib to view bar charts.").pack(pady=8)
        self.refresh()
        self._schedule_refresh()
    def toggle_sort(self) -> None:
        self.sort_by_avg_rtt = not self.sort_by_avg_rtt
        self.refresh()
    def _load_rows(self) -> List[Dict[str, str]]:
        try:
            with open(self.csv_path, "r", newline="", encoding="utf-8") as f:
                reader = csv.DictReader(f)
                if reader.fieldnames != CSV_COLUMNS:
                    raise ValueError("CSV header does not match server schema.")
                # Ignore an incomplete trailing record while the server is writing.
                rows = [r for r in reader if all(r.get(c) is not None for c in CSV_COLUMNS)]
            self.status_var.set(f"{len(rows)} recorded sessions")
            self.cached_rows = rows
            return rows.copy()
        except FileNotFoundError:
            self.status_var.set("Waiting for CSV file...")
            return []
        except (OSError, ValueError, csv.Error) as exc:
            self.status_var.set(f"CSV read error: {exc}")
            return self.cached_rows.copy()
    def refresh(self) -> None:
        rows = self._load_rows()
        flt = self.filter_var.get().strip().lower()
        if flt:
            rows = [r for r in rows if flt in (r.get("client_id") or "").lower()]
        if self.sort_by_avg_rtt:
            rows.sort(key=lambda r: parse_float(r.get("avg_rtt_ms")) if parse_float(r.get("avg_rtt_ms")) is not None else float("inf"))
        self.rows = rows
        x_position = self.tree.xview()[0]
        y_position = self.tree.yview()[0]
        for item in self.tree.get_children():
            self.tree.delete(item)
        jitters: List[float] = []
        labels: List[str] = []
        avg_rtts: List[Optional[float]] = []
        loss_rates: List[Optional[float]] = []
        for idx, r in enumerate(rows, start=1):
            vals = [r.get(c, "") for c in self.tree["columns"]]
            self.tree.insert("", tk.END, values=vals)
            j = parse_float(r.get("jitter_ms"))
            if j is not None:
                jitters.append(j)
            lbl = f"{r.get('client_id', '?')}#{idx}"
            labels.append(lbl)
            avg_rtts.append(parse_float(r.get("avg_rtt_ms")))
            loss_rates.append(parse_float(r.get("packet_loss_rate")))
        self.tree.xview_moveto(x_position)
        self.tree.yview_moveto(y_position)
        if jitters:
            self.summary_var.set(f"Mean session jitter: {sum(jitters) / len(jitters):.2f} ms")
        else:
            self.summary_var.set("Mean session jitter: N/A")
        if self.canvas is not None:
            self.ax_rtt.clear()
            self.ax_loss.clear()
            draw_metric(self.ax_rtt, labels, avg_rtts, "Average RTT (ms)")
            draw_metric(self.ax_loss, labels, loss_rates, "Failed requests (%)")
            self.fig.tight_layout()
            self.canvas.draw()
    def _schedule_refresh(self) -> None:
        self.root.after(self.refresh_ms, self._tick)
    def _tick(self) -> None:
        self.refresh()
        self._schedule_refresh()
def main() -> None:
    parser = argparse.ArgumentParser(description="TCP RTT Monitor Dashboard")
    parser.add_argument("--csv", default="results.csv")
    parser.add_argument("--refresh-ms", type=int, default=2000)
    args = parser.parse_args()
    root = tk.Tk()
    MonitorDashboard(root, args.csv, args.refresh_ms)
    root.mainloop()
if __name__ == "__main__":
    main()