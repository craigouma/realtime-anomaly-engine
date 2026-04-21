"""
dashboard/src/layout.py

Static layout definition for the Anomaly Engine dashboard.
All dynamic content is injected by callbacks.py via component IDs.

Colour palette — dark professional theme:
  BG_PAGE   #0F172A  near-black page background
  BG_CARD   #1E293B  slightly lighter card surfaces
  BG_PLOT   #0F172A  plot background matches page
  TEXT_PRI  #F1F5F9  primary text (off-white)
  TEXT_MUT  #94A3B8  muted / label text (slate-400)
  BORDER    #334155  subtle border (slate-700)
  RED       #EF4444  anomaly markers
  GRAY      #475569  normal transaction markers
"""

from dash import dcc, html

# ---------------------------------------------------------------------------
# Design tokens
# ---------------------------------------------------------------------------
BG_PAGE = "#0F172A"
BG_CARD = "#1E293B"
TEXT_PRI = "#F1F5F9"
TEXT_MUT = "#94A3B8"
BORDER = "#334155"


def _kpi_card(
    label: str,
    value_id: str,
    accent_color: str = TEXT_PRI,
) -> html.Div:
    """Render a single KPI card with a muted label and a large live value."""
    return html.Div(
        style={
            "background": BG_CARD,
            "border": f"1px solid {BORDER}",
            "borderRadius": "10px",
            "padding": "20px 28px",
            "flex": "1",
            "minWidth": "160px",
        },
        children=[
            html.P(
                label,
                style={
                    "color": TEXT_MUT,
                    "fontSize": "12px",
                    "fontWeight": "600",
                    "letterSpacing": "0.08em",
                    "textTransform": "uppercase",
                    "margin": "0 0 10px 0",
                },
            ),
            html.H2(
                "—",
                id=value_id,
                style={
                    "color": accent_color,
                    "fontSize": "34px",
                    "fontWeight": "700",
                    "margin": "0",
                    "fontFamily": "monospace",
                },
            ),
        ],
    )


# ---------------------------------------------------------------------------
# Root layout
# ---------------------------------------------------------------------------
layout = html.Div(
    style={
        "background": BG_PAGE,
        "minHeight": "100vh",
        "fontFamily": "'Courier New', monospace",
        "padding": "28px 36px",
        "boxSizing": "border-box",
    },
    children=[

        # ---- Header ----
        html.Div(
            style={"marginBottom": "28px"},
            children=[
                html.H1(
                    "Real-Time Anomaly Engine",
                    style={"color": TEXT_PRI, "margin": "0", "fontSize": "26px", "fontWeight": "700"},
                ),
                html.P(
                    "Isolation Forest  |  financial-transactions stream  |  live",
                    style={"color": TEXT_MUT, "margin": "6px 0 0 0", "fontSize": "13px"},
                ),
            ],
        ),

        # ---- KPI row ----
        html.Div(
            style={
                "display": "flex",
                "gap": "16px",
                "marginBottom": "28px",
                "flexWrap": "wrap",
            },
            children=[
                _kpi_card("Total Processed",  "kpi-total",        TEXT_PRI),
                _kpi_card("Anomalies Caught", "kpi-anomalies",    "#EF4444"),
                _kpi_card("Anomaly Rate",     "kpi-rate",         "#F59E0B"),
                _kpi_card("Latest IF Score",  "kpi-latest-score", "#60A5FA"),
            ],
        ),

        # ---- Scatter plot ----
        dcc.Graph(
            id="scatter-plot",
            style={"height": "480px"},
            config={
                "displayModeBar": True,
                "modeBarButtonsToRemove": ["lasso2d", "select2d"],
                "displaylogo": False,
            },
        ),

        # ---- Interval driver ----
        dcc.Interval(
            id="interval",
            interval=1_000,    # ms — overridden by settings in app.py
            n_intervals=0,
        ),
    ],
)
