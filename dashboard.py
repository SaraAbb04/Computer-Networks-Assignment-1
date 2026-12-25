"""Live Tkinter + Matplotlib Dashboard for TCP RTT Monitor results.csv."""
import argparse
import csv
import tkinter as tk
from tkinter import ttk
from typing import Dict, List, Optional
try:
    from matplotlib.backends.backend_tkagg import FigureCanvasTkAgg
    from matplotlib.figure import Figure
    HAS_MPL = True
except ImportError:
    HAS_MPL = False
def parse_float(val: Optional[str]) -> Optional[float]:
    if val is None or val == "" or val.lower() == "null":
        return None
    try:
        return float(val)
    except ValueError:
        return None
class MonitorDashboard:
    def __init__(self, root: tk.Tk, csv_path: str, refresh_ms: int = 2000) -> None:
        self.root = root
        self.csv_path = csv_path
        self.refresh_ms = refresh_ms
        self.root.title("TCP RTT Monitor - Dashboard")
        self.root.geometry("1150x740")
        self.rows: List[Dict[str, str]] = []
        self.sort_by_avg_rtt = False
        top_bar = ttk.Frame(root, padding=8)
        top_bar.pack(fill=tk.X)
        ttk.Label(top_bar, text="Filter client_id:").pack(side=tk.LEFT)
        self.filter_var = tk.StringVar()
        filter_entry = ttk.Entry(top_bar, textvariable=self.filter_var, width=20)
        filter_entry.pack(side=tk.LEFT, padx=6)
        ttk.Button(top_bar, text="Apply / Refresh", command=self.refresh).pack(side=tk.LEFT, padx=4)
        ttk.Button(top_bar, text="Sort by Avg RTT", command=self.toggle_sort).pack(side=tk.LEFT, padx=4)
        self.summary_var = tk.StringVar(value="Avg Jitter: N/A")
        ttk.Label(top_bar, textvariable=self.summary_var).pack(side=tk.RIGHT, padx=8)
        columns = ("client_id", "session_id", "successful_pings", "lost_pings", "retransmissions", "packet_loss_rate", "avg_rtt_ms", "jitter_ms", "timeout_ms",)
        self.tree = ttk.Treeview(root, columns=columns, show="headings", height=12)
        for col in columns:
            self.tree.heading(col, text=col)
            self.tree.column(col, width=115, anchor=tk.CENTER)
        self.tree.pack(fill=tk.X, padx=8, pady=4)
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
                return list(csv.DictReader(f))
        except FileNotFoundError:
            return []
    def refresh(self) -> None:
        rows = self._load_rows()
        flt = self.filter_var.get().strip().lower()
        if flt:
            rows = [r for r in rows if flt in (r.get("client_id") or "").lower()]
        if self.sort_by_avg_rtt:
            rows.sort(key=lambda r: parse_float(r.get("avg_rtt_ms")) if parse_float(r.get("avg_rtt_ms")) is not None else float("inf"))
        self.rows = rows
        for item in self.tree.get_children():
            self.tree.delete(item)
        jitters: List[float] = []
        labels: List[str] = []
        avg_rtts: List[float] = []
        loss_rates: List[float] = []
        for idx, r in enumerate(rows, start=1):
            vals = [r.get(c, "") for c in self.tree["columns"]]
            self.tree.insert("", tk.END, values=vals)
            j = parse_float(r.get("jitter_ms"))
            if j is not None:
                jitters.append(j)
            lbl = f"{r.get('client_id', '?')}#{idx}"
            labels.append(lbl)
            avg_rtts.append(parse_float(r.get("avg_rtt_ms")) or 0.0)
            loss_rates.append(parse_float(r.get("packet_loss_rate")) or 0.0)
        if jitters:
            self.summary_var.set(f"Avg Jitter: {sum(jitters) / len(jitters):.2f} ms")
        else:
            self.summary_var.set("Avg Jitter: N/A")
        if self.canvas is not None:
            self.ax_rtt.clear()
            self.ax_loss.clear()
            self.ax_rtt.bar(labels, avg_rtts)
            self.ax_rtt.set_title("Average RTT (ms)")
            self.ax_rtt.tick_params(axis="x", rotation=25)
            self.ax_loss.bar(labels, loss_rates)
            self.ax_loss.set_title("Packet Loss Rate (%)")
            self.ax_loss.tick_params(axis="x", rotation=25)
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
