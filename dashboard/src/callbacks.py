"""
dashboard/src/callbacks.py

All Dash reactivity lives here. A single dcc.Interval fires every second
and triggers one callback that rebuilds both the figure and all four KPI
cards from a snapshot of the shared deque.

Snapshot strategy:
  The background Kafka thread holds the lock only long enough to copy the
  deque into a list.  The rest of the callback (DataFrame build, Plotly
  figure construction) runs lock-free so the Kafka thread is never blocked
  by rendering work.
"""

from __future__ import annotations

import threading
from collections import deque

import pandas as pd
import plotly.graph_objects as go
from dash import Input, Output

# ---------------------------------------------------------------------------
# Design tokens (kept in sync with layout.py by keeping both minimal)
# ---------------------------------------------------------------------------
BG_PAGE = "#0F172A"
BG_CARD = "#1E293B"
TEXT_PRI = "#F1F5F9"
TEXT_MUT = "#94A3B8"
GRID_COL = "#1E293B"
NORMAL_COL = "#475569"
ANOMALY_COL = "#EF4444"


def _empty_figure() -> go.Figure:
    """Return a styled empty figure shown during cold-start warmup."""
    fig = go.Figure()
    fig.update_layout(
        paper_bgcolor=BG_PAGE,
        plot_bgcolor=BG_CARD,
        font=dict(color=TEXT_PRI, family="monospace"),
        xaxis=dict(showgrid=False, zeroline=False, color=TEXT_MUT),
        yaxis=dict(showgrid=False, zeroline=False, color=TEXT_MUT),
        annotations=[
            dict(
                text="Waiting for scored transactions…",
                x=0.5, y=0.5,
                xref="paper", yref="paper",
                showarrow=False,
                font=dict(size=16, color=TEXT_MUT),
            )
        ],
        margin=dict(l=60, r=20, t=50, b=60),
    )
    return fig


def register_callbacks(app, window: deque, lock: threading.Lock) -> None:
    """
    Bind all callbacks to `app`.

    Called once from app.py after the Dash app is created. Closures over
    `window` and `lock` avoid global state.
    """

    @app.callback(
        Output("scatter-plot",   "figure"),
        Output("kpi-total",      "children"),
        Output("kpi-anomalies",  "children"),
        Output("kpi-rate",       "children"),
        Output("kpi-latest-score", "children"),
        Input("interval",        "n_intervals"),
    )
    def refresh_dashboard(_n_intervals: int):
        # --- Snapshot: hold the lock only for the copy ---
        with lock:
            snapshot = list(window)

        if not snapshot:
            return _empty_figure(), "—", "—", "—", "—"

        # --- Build DataFrame ---
        df = pd.DataFrame([
            {
                "timestamp":         tx.timestamp,
                "amount":            tx.amount,
                "predicted_anomaly": tx.predicted_anomaly,
                "if_score":          tx.if_score,
                "transaction_id":    tx.transaction_id,
                "user_id":           tx.user_id,
                "merchant_category": tx.merchant_category,
                "is_ground_truth":   tx.is_synthetic_anomaly,
            }
            for tx in snapshot
        ])

        normal    = df[~df["predicted_anomaly"]]
        anomalies = df[df["predicted_anomaly"]]

        # --- Build figure ---
        fig = go.Figure()

        # Normal transactions — small, muted dots
        fig.add_trace(go.Scatter(
            x=normal["timestamp"],
            y=normal["amount"],
            mode="markers",
            name="Normal",
            marker=dict(color=NORMAL_COL, size=5, opacity=0.55),
            hovertemplate=(
                "<b>Normal</b><br>"
                "Amount: $%{y:,.2f}<br>"
                "Time: %{x|%H:%M:%S}<br>"
                "<extra></extra>"
            ),
        ))

        # Anomalies — large red X markers with rich hover
        if not anomalies.empty:
            fig.add_trace(go.Scatter(
                x=anomalies["timestamp"],
                y=anomalies["amount"],
                mode="markers",
                name="Anomaly",
                marker=dict(
                    color=ANOMALY_COL,
                    size=14,
                    symbol="x",
                    line=dict(width=2.5, color=ANOMALY_COL),
                ),
                customdata=anomalies[[
                    "transaction_id", "user_id",
                    "merchant_category", "if_score", "is_ground_truth",
                ]].values,
                hovertemplate=(
                    "<b>ANOMALY FLAGGED</b><br>"
                    "TX:       %{customdata[0]}<br>"
                    "User:     %{customdata[1]}<br>"
                    "Category: %{customdata[2]}<br>"
                    "Amount:   $%{y:,.2f}<br>"
                    "IF Score: %{customdata[3]:.4f}<br>"
                    "Ground truth: %{customdata[4]}<br>"
                    "<extra></extra>"
                ),
            ))

        fig.update_layout(
            paper_bgcolor=BG_PAGE,
            plot_bgcolor=BG_CARD,
            font=dict(color=TEXT_PRI, family="monospace"),
            title=dict(
                text=f"Live Transaction Stream — rolling {len(df):,} records",
                font=dict(size=13, color=TEXT_MUT),
                x=0,
            ),
            xaxis=dict(
                title="Time (UTC)",
                gridcolor=GRID_COL,
                showgrid=True,
                color=TEXT_MUT,
                tickformat="%H:%M:%S",
            ),
            yaxis=dict(
                title="Amount ($)",
                gridcolor=GRID_COL,
                showgrid=True,
                color=TEXT_MUT,
                tickprefix="$",
                tickformat=",.0f",
            ),
            legend=dict(
                bgcolor=BG_CARD,
                bordercolor=GRID_COL,
                borderwidth=1,
                font=dict(size=12),
            ),
            margin=dict(l=70, r=20, t=50, b=60),
            hovermode="closest",
            # Preserve user zoom/pan across interval updates
            uirevision="constant",
        )

        # --- KPI values ---
        total      = len(df)
        n_anomaly  = len(anomalies)
        rate       = f"{n_anomaly / total * 100:.1f}%" if total else "—"
        last_score = f"{df['if_score'].iloc[-1]:.4f}"

        return fig, f"{total:,}", f"{n_anomaly:,}", rate, last_score
