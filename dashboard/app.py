
import streamlit as st
import pandas as pd
import plotly.express as px
import plotly.graph_objects as go
from pathlib import Path
import sys

# Add project root to path
sys.path.append(str(Path(__file__).parent.parent))
from analysis.visualization_helpers import plot_velocity_heatmap, plot_tip_vs_surcharge, plot_tip_economics, generate_audit_pdf
from config import AGGREGATED_DATA_DIR

st.set_page_config(page_title="NYC Congestion Pricing Audit 2025", layout="wide", initial_sidebar_state="expanded")

# Custom CSS for "Smooth Black" Theme
st.markdown("""
<style>
    /* Force dark background */
    .stApp {
        background-color: #000000;
    }
    /* Aggressive white font color for everything */
    html, body, [class*="st-"], .stMarkdown, .stText, p, div, span, label, h1, h2, h3, h4, th, td {
        color: #FFFFFF !important;
    }
    
    /* Metrics and dataframes readability */
    [data-testid="stMetricValue"] { color: #00ADB5 !important; }
    [data-testid="stMetricLabel"] { color: #FFFFFF !important; }
    
    /* Tabs styling */
    .stTabs [data-baseweb="tab-list"] {
        gap: 10px;
    }
    .stTabs [data-baseweb="tab"] {
        height: 50px;
        white-space: pre-wrap;
        background-color: #1E1E1E;
        border-radius: 4px 4px 0px 0px;
        color: #FFFFFF !important;
    }
    .stTabs [aria-selected="true"] {
        background-color: #333333;
        color: #00ADB5 !important;
    }

    /* Headers color */
    h1, h2, h3, h4 {
        color: #00ADB5 !important;
    }
</style>
""", unsafe_allow_html=True)

st.title("NYC Congestion Pricing Audit 2025")
st.markdown("### Compliance, Velocity, and Weather Impact Analysis")

# Load Data
@st.cache_data
def load_data():
    data = {}
    try:
        data['vol'] = pd.read_csv(AGGREGATED_DATA_DIR / "yellow_green_volume.csv")
        data['vel'] = pd.read_csv(AGGREGATED_DATA_DIR / "velocity_heatmap.csv")
        data['eco'] = pd.read_csv(AGGREGATED_DATA_DIR / "tip_vs_surcharge.csv")
        data['weather'] = pd.read_csv(AGGREGATED_DATA_DIR / "weather_elasticity.csv")
        data['q1'] = pd.read_csv(AGGREGATED_DATA_DIR / "q1_comparison.csv")
        data['ghost'] = pd.read_csv(AGGREGATED_DATA_DIR / "ghost_vendors.csv")
    except Exception as e:
        st.error(f"Data loading error: {e}")
    return data

data = load_data()

tab1, tab2, tab3, tab4, tab5 = st.tabs(["Zone Impact", "Velocity Heatmap", "Tip vs Surcharge", "Weather Elasticity", "Audit & Comparisons"])



with tab1:
    st.header("Impact Analysis: Zone Volume Trends")
    
    if 'vol' in data:
        df_vol = data['vol'].copy()
        df_vol['period'] = df_vol['year'].astype(str) + '-Q' + df_vol['quarter'].astype(str)
        df_vol = df_vol.sort_values(['year', 'quarter'])
        
        st.subheader("Long-Term Trip Volume Trend")
        # Explicit taxi colors for brand-accurate analysis
        taxi_colors = {"green": "#00FF00", "yellow": "#F1C40F"}
        
        fig = px.bar(df_vol, x='period', y='count', color='taxi_type', 
                     facet_row='taxi_type',
                     title="Quarterly Trip Volume (Verified System Data)", 
                     template='plotly_dark',
                     color_discrete_map=taxi_colors,
                     category_orders={"taxi_type": ["yellow", "green"]})
        
        fig.add_vline(x="2025-Q1", line_width=2, line_dash="dash", line_color="#FF4B4B")
        fig.add_annotation(x="2025-Q1", y=1.05, yref="paper", text="Congestion Pricing Marker", showarrow=False, font=dict(color="#FF4B4B"))
        fig.update_layout(paper_bgcolor='rgba(0,0,0,0)', plot_bgcolor='rgba(0,0,0,0)', showlegend=True)
        fig.update_yaxes(matches=None, gridcolor='#333333') 
        st.plotly_chart(fig, use_container_width=True)
        
        if 'q1' in data:
            st.markdown("---")
            st.subheader("Impact Assessment (Q1 2024 vs Q1 2025)")
            df_q1 = data['q1']
            q1_summary = df_q1.groupby('year')['count'].sum()
            if 2024 in q1_summary and 2025 in q1_summary:
                v24, v25 = q1_summary[2024], q1_summary[2025]
                delta = ((v25 - v24) / v24) * 100
                m1, m2, m3 = st.columns(3)
                m1.metric("2024 BASELINE", f"{v24:,.0f}")
                m2.metric("2025 REALIZED", f"{v25:,.0f}")
                m3.metric("VARIANCE", f"{delta:.1f}%", delta=f"{delta:.1f}%", delta_color="normal")
            
            # Filter for specific Q1 comparison and ensure categorical coloring
            df_q1_plot = df_q1[df_q1['year'].isin([2024, 2025])].copy()
            df_q1_plot['year'] = df_q1_plot['year'].astype(str)
            
            # Differentiate 2024 and 2025 using colors
            year_colors = {"2024": "#666666", "2025": "#00ADB5"} # Gray for 2024, Cyan for 2025
            
            fig_q1 = px.bar(df_q1_plot, x='month', y='count', color='year', 
                            barmode='group', facet_col='taxi_type',
                            title="Month-by-Month Q1 Comparison (2024 vs 2025)", 
                            template='plotly_dark',
                            color_discrete_map=year_colors,
                            category_orders={"taxi_type": ["yellow", "green"], "year": ["2024", "2025"]})
            
            fig_q1.update_layout(paper_bgcolor='rgba(0,0,0,0)', plot_bgcolor='rgba(0,0,0,0)', showlegend=True)
            # Allow independent Y-axes so Green taxi trends are visible
            fig_q1.update_yaxes(matches=None, showgrid=True, gridcolor='#333333') 
            st.plotly_chart(fig_q1, use_container_width=True)
            
            st.caption("(Placeholder for Folium Map - requires aggregated zone-level data)")
    else:
        st.info("System Volume Data Unavailable.")

with tab2:
    st.header("Congestion Velocity Heatmaps")
    if 'vel' in data:
        df_vel = data['vel']
        col_f1, col_f2 = st.columns(2)
        with col_f1:
            zone_filter = st.radio("Select Zone Scope:", ["Inside Congestion Zone", "Outside Congestion Zone"], horizontal=True)
            is_inside = (zone_filter == "Inside Congestion Zone")
        with col_f2:
            view_mode = st.radio("Analytical Mode:", ["Verify Single Year", "Comparison (2024 vs 2025)"], horizontal=True)
            
        if view_mode == "Verify Single Year":
            selected_year = st.selectbox("Audit Year:", [2025, 2024])
            subset = df_vel[(df_vel['inside_zone'] == is_inside) & (df_vel['year'] == selected_year)]
            st.subheader(f"{selected_year} Analytics - {zone_filter}")
            fig = plot_velocity_heatmap(subset)
            if fig:
                fig.update_layout(coloraxis_colorbar=dict(title="MPH"))
                st.plotly_chart(fig, use_container_width=True)
        else:
            st.subheader(f"Comparison: 2024 vs 2025 ({zone_filter})")
            c1, c2 = st.columns(2)
            with c1:
                st.markdown("#### 2024 (Before)")
                fig_24 = plot_velocity_heatmap(df_vel[(df_vel['inside_zone'] == is_inside) & (df_vel['year'] == 2024)])
                if fig_24: st.plotly_chart(fig_24, use_container_width=True)
            with c2:
                st.markdown("#### 2025 (After)")
                fig_25 = plot_velocity_heatmap(df_vel[(df_vel['inside_zone'] == is_inside) & (df_vel['year'] == 2025)])
                if fig_25: st.plotly_chart(fig_25, use_container_width=True)
    else:
        st.info("Velocity Metrics Pending.")

with tab3:
    st.header("💰 Tip Economics Analysis")
    st.markdown("""
    <div style="background-color: #111111; padding: 15px; border-left: 5px solid #00ADB5; border-radius: 5px; color: #FFFFFF; margin-bottom: 20px;">
        <p style="margin: 0; font-weight: bold;">Hypothesis: <span style="font-weight: normal;">Higher congestion tolls reduce disposable income passengers leave for drivers.</span></p>
    </div>
    """, unsafe_allow_html=True)
    
    if 'eco' in data:
        fig_eco = plot_tip_economics(data['eco'])
        if fig_eco: st.plotly_chart(fig_eco, use_container_width=True)
        st.subheader("🔍 Correlation Analysis")
        corr = data['eco']['avg_tip_pct'].corr(data['eco']['avg_surcharge'])
        st.metric("Correlation Coefficient", f"{corr:.4f}")
    else:
        st.info("Economics data missing.")

with tab4:
    st.header("Rain Tax (Weather Impact)")
    if 'weather' in data:
        df_weather = data['weather']
        st.metric("Rain Elasticity (Correlation)", f"{df_weather['total_trips'].corr(df_weather['precipitation']):.4f}")
        fig = px.scatter(df_weather, x='precipitation', y='total_trips', trendline="ols",
                         template='plotly_dark', color_discrete_sequence=['#00ADB5'])
        fig.update_layout(paper_bgcolor='rgba(0,0,0,0)', plot_bgcolor='rgba(0,0,0,0)')
        st.plotly_chart(fig, use_container_width=True)
    else:
        st.info("Weather data missing.")

with tab5:
    st.header("📋 Audit & Policy Report")
    summary_data = {'revenue': 0.0, 'elasticity': 0.0, 'vendors': pd.DataFrame(), 'recommendations': []}
    
    col1, col2 = st.columns(2)
    if 'eco' in data and 'vol' in data:
        df_2025 = data['eco'][data['eco']['year'] == 2025]
        total_2025_trips = data['vol'][data['vol']['year'] == 2025]['count'].sum()
        avg_surcharge = df_2025['avg_surcharge'].mean()
        summary_data['revenue'] = total_2025_trips * avg_surcharge
        with col1:
            st.metric("Total Est. 2025 Surcharge Revenue", f"${summary_data['revenue']:,.2f}")
            st.caption(f"Basis: {total_2025_trips:,.0f} trips @ ${avg_surcharge:.2f} avg")

    if 'weather' in data:
        summary_data['elasticity'] = data['weather']['total_trips'].corr(data['weather']['precipitation'])
        with col2:
            st.metric("Rain Elasticity Score", f"{summary_data['elasticity']:.4f}")

    st.markdown("---")
    st.subheader("🕵️ Top 5 'Suspicious' Vendors (Ghost Trips)")
    if 'ghost' in data:
        summary_data['vendors'] = data['ghost']
        # Show real Vendor IDs (1, 2, 6, 7) instead of dataframe indices (0, 1, 2, 3)
        st.dataframe(summary_data['vendors'].set_index('vendor_id'), use_container_width=True)
        top_v = summary_data['vendors'].iloc[0]['vendor_id']
        summary_data['recommendations'].append(f"Audit Vendor {top_v} for potential GPS spoofing.")

    st.markdown("---")
    st.subheader("💡 Policy Recommendations")
    summary_data['recommendations'].extend([
        "Maintain flat surcharge structure as weather elasticity is low.",
        "Enable real-time meter-level monitoring to prevent 'Ghost Trip' leakage."
    ])
    for rec in summary_data['recommendations']:
        st.write(f"✅ {rec}")

    if st.button("📥 Generate & Download Audit Report (PDF)"):
        with st.spinner("Processing PDF..."):
            pdf_bytes = generate_audit_pdf(summary_data)
            st.download_button(label="Download Audit PDF", data=pdf_bytes, file_name="NYC_Audit_Report_2025.pdf", mime="application/pdf")
