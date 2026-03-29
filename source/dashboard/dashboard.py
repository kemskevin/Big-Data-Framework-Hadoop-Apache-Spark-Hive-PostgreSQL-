# -*- coding: utf-8 -*-
"""
dashboard/dashboard.py
----------------------
Dashboard Streamlit - Analyse du Trafic Aerien Americain
Connecte directement a postgres-gold (datamarts)

5 graphiques :
  1. Classement compagnies par ponctualite (bar chart horizontal)
  2. Evolution mensuelle des retards (line chart)
  3. Top 20 routes les plus frequentees (bar chart)
  4. Heatmap retards par jour et tranche horaire
  5. Classement aeroports par volume de trafic (bar chart)

Usage :
  pip install streamlit plotly psycopg2-binary pandas
  streamlit run dashboard.py
"""

import streamlit as st
import psycopg2
import psycopg2.extras
import pandas as pd
import plotly.express as px
import plotly.graph_objects as go
import os

# ─────────────────────────────────────────────
# Config page
# ─────────────────────────────────────────────
st.set_page_config(
    page_title="Aviation Analytics",
    page_icon="✈",
    layout="wide",
    initial_sidebar_state="expanded"
)

# ─────────────────────────────────────────────
# Connexion PostgreSQL
# ─────────────────────────────────────────────
PG_HOST = os.getenv("PG_HOST", "localhost")
PG_PORT = int(os.getenv("PG_PORT", "5434"))
PG_DB   = os.getenv("PG_DB",   "gold")
PG_USER = os.getenv("PG_USER", "gold_user")
PG_PASS = os.getenv("PG_PASS", "gold_pass")


@st.cache_data(ttl=300)
def run_query(sql: str) -> pd.DataFrame:
    conn = psycopg2.connect(
        host=PG_HOST, port=PG_PORT,
        dbname=PG_DB, user=PG_USER, password=PG_PASS
    )
    df = pd.read_sql(sql, conn)
    conn.close()
    return df


# ─────────────────────────────────────────────
# Sidebar filtres
# ─────────────────────────────────────────────
st.sidebar.title("✈ Aviation Analytics")
st.sidebar.markdown("**Trafic aerien americain**")
st.sidebar.markdown("Periode : 2005 – 2008")
st.sidebar.divider()

# Filtre mois
months = run_query("SELECT DISTINCT year_month FROM dm_carrier_performance ORDER BY 1")
month_list = ["Tous"] + months["year_month"].tolist()
selected_month = st.sidebar.selectbox("Mois", month_list, index=0)

# Filtre compagnie
carriers = run_query("SELECT DISTINCT unique_carrier, airline_name FROM dm_carrier_performance ORDER BY 2")
carrier_options = ["Toutes"] + [
    f"{row['unique_carrier']} - {row['airline_name']}"
    for _, row in carriers.iterrows()
]
selected_carrier = st.sidebar.selectbox("Compagnie", carrier_options, index=0)
carrier_code = selected_carrier.split(" - ")[0] if selected_carrier != "Toutes" else None

st.sidebar.divider()
st.sidebar.markdown("**Connexion**")
st.sidebar.markdown(f"`{PG_HOST}:{PG_PORT}/{PG_DB}`")

# ─────────────────────────────────────────────
# Header
# ─────────────────────────────────────────────
st.title("✈ Aviation Data Platform")
st.markdown("### Analyse du trafic aerien commercial americain — 2005 a 2008")
st.divider()

# KPI cards
col1, col2, col3, col4 = st.columns(4)

kpi = run_query("""
    SELECT
        SUM(total_flights)       AS total_flights,
        AVG(avg_arr_delay_min)   AS avg_delay,
        AVG(cancellation_rate)   AS avg_cancel_rate,
        COUNT(DISTINCT unique_carrier) AS nb_carriers
    FROM dm_carrier_performance
""")

col1.metric("Total vols",         f"{int(kpi['total_flights'][0]):,}")
col2.metric("Retard moyen (min)", f"{kpi['avg_delay'][0]:.1f}")
col3.metric("Taux annulation",    f"{kpi['avg_cancel_rate'][0]:.2f}%")
col4.metric("Compagnies",         f"{int(kpi['nb_carriers'][0])}")

st.divider()

# ─────────────────────────────────────────────
# Graphique 1 — Ponctualite par compagnie
# ─────────────────────────────────────────────
st.subheader("📊 Graphique 1 — Classement des compagnies par ponctualite")

where1 = f"WHERE year_month = '{selected_month}'" if selected_month != "Tous" else ""
df1 = run_query(f"""
    SELECT
        unique_carrier,
        airline_name,
        ROUND(AVG(pct_on_time)::numeric, 1)       AS pct_on_time,
        ROUND(AVG(avg_arr_delay_min)::numeric, 1)  AS avg_delay,
        SUM(total_flights)                         AS total_flights
    FROM dm_carrier_performance
    {where1}
    GROUP BY unique_carrier, airline_name
    ORDER BY pct_on_time DESC
    LIMIT 20
""")

if not df1.empty:
    df1["label"] = df1["unique_carrier"] + " - " + df1["airline_name"].str[:25]
    fig1 = px.bar(
        df1, x="pct_on_time", y="label",
        orientation="h",
        color="pct_on_time",
        color_continuous_scale="RdYlGn",
        labels={"pct_on_time": "% vols a l'heure", "label": "Compagnie"},
        title=f"Top 20 compagnies — ponctualite {'(' + selected_month + ')' if selected_month != 'Tous' else '(toutes periodes)'}",
        text="pct_on_time"
    )
    fig1.update_traces(texttemplate="%{text:.1f}%", textposition="outside")
    fig1.update_layout(height=550, coloraxis_showscale=False, yaxis=dict(autorange="reversed"))
    st.plotly_chart(fig1, use_container_width=True)

st.divider()

# ─────────────────────────────────────────────
# Graphique 2 — Evolution mensuelle des retards
# ─────────────────────────────────────────────
st.subheader("📈 Graphique 2 — Evolution mensuelle des retards moyens")

where2 = f"WHERE unique_carrier = '{carrier_code}'" if carrier_code else ""
df2 = run_query(f"""
    SELECT
        year_month,
        unique_carrier,
        airline_name,
        ROUND(AVG(avg_arr_delay_min)::numeric, 2) AS avg_arr_delay,
        ROUND(AVG(avg_dep_delay_min)::numeric, 2) AS avg_dep_delay,
        SUM(total_flights) AS total_flights
    FROM dm_carrier_performance
    {where2}
    GROUP BY year_month, unique_carrier, airline_name
    ORDER BY year_month, unique_carrier
""")

if not df2.empty:
    if carrier_code:
        fig2 = px.line(
            df2, x="year_month", y=["avg_arr_delay", "avg_dep_delay"],
            labels={"value": "Retard moyen (min)", "year_month": "Mois", "variable": "Type"},
            title=f"Evolution retards — {selected_carrier}",
            markers=True
        )
    else:
        top5 = df2.groupby("unique_carrier")["total_flights"].sum().nlargest(5).index.tolist()
        df2_top = df2[df2["unique_carrier"].isin(top5)]
        fig2 = px.line(
            df2_top, x="year_month", y="avg_arr_delay",
            color="unique_carrier",
            labels={"avg_arr_delay": "Retard arrivee moyen (min)", "year_month": "Mois"},
            title="Evolution retards moyens — Top 5 compagnies",
            markers=True
        )
    fig2.update_layout(height=450, xaxis_tickangle=-45)
    st.plotly_chart(fig2, use_container_width=True)

st.divider()

# ─────────────────────────────────────────────
# Graphique 3 — Top 20 routes
# ─────────────────────────────────────────────
st.subheader("🗺️ Graphique 3 — Top 20 routes les plus frequentees")

where3 = f"WHERE year_month = '{selected_month}'" if selected_month != "Tous" else ""
df3 = run_query(f"""
    SELECT
        origin_code || ' → ' || dest_code        AS route,
        origin_city || ' → ' || dest_city        AS route_label,
        SUM(total_flights)                        AS total_flights,
        ROUND(AVG(avg_arr_delay_min)::numeric, 1) AS avg_delay,
        ROUND(AVG(avg_distance_miles)::numeric, 0) AS avg_distance
    FROM dm_route_traffic
    {where3}
    GROUP BY origin_code, dest_code, origin_city, dest_city
    ORDER BY total_flights DESC
    LIMIT 20
""")

if not df3.empty:
    fig3 = px.bar(
        df3, x="total_flights", y="route",
        orientation="h",
        color="avg_delay",
        color_continuous_scale="RdYlGn_r",
        labels={"total_flights": "Nombre de vols", "route": "Route", "avg_delay": "Retard moyen (min)"},
        title=f"Top 20 routes {'(' + selected_month + ')' if selected_month != 'Tous' else '(toutes periodes)'}",
        hover_data=["route_label", "avg_distance"]
    )
    fig3.update_layout(height=550, yaxis=dict(autorange="reversed"))
    st.plotly_chart(fig3, use_container_width=True)

st.divider()

# ─────────────────────────────────────────────
# Graphique 4 — Heatmap retards
# ─────────────────────────────────────────────
st.subheader("🔥 Graphique 4 — Heatmap retards par jour et tranche horaire")

where4_parts = []
if selected_month != "Tous":
    where4_parts.append(f"year_month = '{selected_month}'")
if carrier_code:
    where4_parts.append(f"carrier_code = '{carrier_code}'")
where4 = "WHERE " + " AND ".join(where4_parts) if where4_parts else ""

df4 = run_query(f"""
    SELECT
        day_of_week,
        dep_hour_slot,
        ROUND(AVG(avg_arr_delay_min)::numeric, 1) AS avg_delay,
        SUM(total_flights) AS total_flights
    FROM dm_delay_analysis
    {where4}
    GROUP BY day_of_week, dep_hour_slot
    ORDER BY day_of_week, dep_hour_slot
""")

if not df4.empty:
    day_map = {1: "Lundi", 2: "Mardi", 3: "Mercredi",
               4: "Jeudi", 5: "Vendredi", 6: "Samedi", 7: "Dimanche"}
    df4["jour"] = df4["day_of_week"].map(day_map)
    pivot = df4.pivot_table(index="jour", columns="dep_hour_slot",
                            values="avg_delay", aggfunc="mean")
    day_order = ["Lundi", "Mardi", "Mercredi", "Jeudi", "Vendredi", "Samedi", "Dimanche"]
    pivot = pivot.reindex([d for d in day_order if d in pivot.index])

    fig4 = px.imshow(
        pivot,
        color_continuous_scale="RdYlGn_r",
        labels={"x": "Tranche horaire", "y": "Jour", "color": "Retard moyen (min)"},
        title="Heatmap retards moyens par jour et tranche horaire",
        aspect="auto",
        text_auto=".1f"
    )
    fig4.update_layout(height=380)
    st.plotly_chart(fig4, use_container_width=True)

st.divider()

# ─────────────────────────────────────────────
# Graphique 5 — Top aeroports
# ─────────────────────────────────────────────
st.subheader("🏆 Graphique 5 — Classement des aeroports par volume de trafic")

where5 = f"WHERE year_month = '{selected_month}'" if selected_month != "Tous" else ""
df5 = run_query(f"""
    SELECT
        airport_code,
        airport_name,
        city,
        SUM(departures)       AS total_departures,
        SUM(arrivals)         AS total_arrivals,
        SUM(total_movements)  AS total_movements,
        ROUND(AVG(avg_dep_delay_min)::numeric, 1) AS avg_dep_delay,
        ROUND(AVG(avg_arr_delay_min)::numeric, 1) AS avg_arr_delay
    FROM dm_airport_activity
    {where5}
    GROUP BY airport_code, airport_name, city
    ORDER BY total_movements DESC
    LIMIT 25
""")

if not df5.empty:
    df5["label"] = df5["airport_code"] + " - " + df5["city"]
    fig5 = go.Figure()
    fig5.add_trace(go.Bar(
        y=df5["label"], x=df5["total_departures"],
        name="Departs", orientation="h",
        marker_color="#2196F3"
    ))
    fig5.add_trace(go.Bar(
        y=df5["label"], x=df5["total_arrivals"],
        name="Arrivees", orientation="h",
        marker_color="#4CAF50"
    ))
    fig5.update_layout(
        barmode="stack",
        height=650,
        title=f"Top 25 aeroports par volume {'(' + selected_month + ')' if selected_month != 'Tous' else '(toutes periodes)'}",
        xaxis_title="Nombre de mouvements",
        yaxis=dict(autorange="reversed"),
        legend=dict(orientation="h", yanchor="bottom", y=1.02)
    )
    st.plotly_chart(fig5, use_container_width=True)

st.divider()
st.caption("Data Engineering M1 — Aviation Data Platform | Source : BTS + OpenFlights via Kaggle")
