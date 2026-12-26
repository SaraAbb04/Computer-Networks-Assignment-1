"""Headless tests for dashboard numeric handling and chart rendering."""
import unittest
try:
    from dashboard import HAS_MPL, draw_metric, parse_float
except ImportError:
    HAS_MPL = False
    parse_float = None

@unittest.skipIf(parse_float is None, "Tkinter is not installed")
class TestDashboard(unittest.TestCase):
    def test_numeric_fields(self):
        for value in (None, "", "null", " NaN ", "inf", "bad", "-1"):
            self.assertIsNone(parse_float(value))
        self.assertEqual(parse_float("0.0"), 0)
        self.assertEqual(parse_float("12.34"), 12.34)

    @unittest.skipUnless(HAS_MPL, "Matplotlib is not installed")
    def test_missing_rtt_is_not_zero_bar(self):
        from matplotlib.figure import Figure
        from matplotlib.backends.backend_agg import FigureCanvasAgg

        fig = Figure()
        ax = fig.add_subplot()
        draw_metric(ax, ["missing", "zero", "normal"], [None, 0, 5], "RTT")
        FigureCanvasAgg(fig).draw()
        self.assertEqual(len(ax.patches), 2)
        self.assertEqual([patch.get_height() for patch in ax.patches], [0, 5])
        self.assertEqual(ax.texts[0].get_text(), "N/A")

if __name__ == "__main__":
    unittest.main()