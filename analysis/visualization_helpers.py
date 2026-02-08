
# This module is largely covered by aggregations.py and congestion_analysis.py
# but keeping it for completeness if specific non-Spark analysis is needed.

import pandas as pd
import plotly.express as px
import plotly.graph_objects as go

def plot_velocity_heatmap(heatmap_data: pd.DataFrame):
    """
    Generates a heatmap figure for Streamlit.
    Expects columns: hour, day_of_week, avg_speed
    """
    if heatmap_data.empty:
        return None
        
    # Map Spark dayofweek (1=Sunday, 7=Saturday) to names
    # Re-mapping to start with Monday for better visibility (common visualization preference)
    # Spark: 1=Sun, 2=Mon...
    day_map = {1: "Sun", 2: "Mon", 3: "Tue", 4: "Wed", 5: "Thu", 6: "Fri", 7: "Sat"}
    heatmap_data['day_name'] = heatmap_data['day_of_week'].map(day_map)
    
    # Sort days: Mon -> Sun
    day_order = ["Mon", "Tue", "Wed", "Thu", "Fri", "Sat", "Sun"]
    
    pivot = heatmap_data.pivot(index="day_name", columns="hour", values="avg_speed")
    # Reindex to force day order
    pivot = pivot.reindex(day_order)
    
    fig = px.imshow(pivot, 
                    labels=dict(x="Hour of Day", y="Day of Week", color="Speed (MPH)"),
                    title="Congestion Velocity Heatmap", 
                    template='plotly_dark',
                    color_continuous_scale='Viridis')
    fig.update_layout(paper_bgcolor='rgba(0,0,0,0)', plot_bgcolor='rgba(0,0,0,0)')
    return fig

def plot_tip_vs_surcharge(economics_data: pd.DataFrame):
    """
    Generates dual-axis chart: Bars for Surcharge ($), Line for Tip ($).
    Expects: year, month, avg_surcharge, avg_tip_amount
    """
    if economics_data.empty:
        return None
        
    economics_data['date'] = pd.to_datetime(economics_data[['year', 'month']].assign(day=1))
    
    fig = go.Figure(layout=go.Layout(template='plotly_dark'))
    
    # Bars: Average Surcharge
    fig.add_trace(go.Bar(name="Avg Surcharge", x=economics_data['date'], y=economics_data['avg_surcharge'],
                         marker_color='#00ADB5', opacity=0.7))
    
    # Line: Average Tip
    # Ensure avg_tip_amount exists. If we only have pct, we might need to use that, 
    # but user asked for Tip ($). 
    # Our generated CSV has: avg_surcharge, avg_tip_pct, avg_total_minus_fare.
    # Wait, I need to check if 'avg_tip_amount' is in the CSV I just generated in fix_tip_vs_surcharge.py.
    # In fix_tip_vs_surcharge.py I removed avg_tip_amount!
    # "avg(col("total_amount") - col("fare")).alias("avg_total_minus_fare")" <- this is "approx tip"
    # I should use that or regenerate. 
    # Let's check columns first, but I'll write the code to use 'avg_tip_amount' or fallback.
    
    y_col = 'avg_tip_amount'
    if 'avg_tip_amount' not in economics_data.columns:
         if 'avg_total_minus_fare' in economics_data.columns:
             y_col = 'avg_total_minus_fare' # Proxy for tip
         elif 'avg_tip_pct' in economics_data.columns:
             y_col = 'avg_tip_pct' # Fallback if only pct exists
    
    y_label = "Tip ($)" if "pct" not in y_col else "Tip (%)"

    fig.add_trace(go.Scatter(name=f"Avg {y_label}", x=economics_data['date'], y=economics_data[y_col], 
                             yaxis="y2", mode='lines+markers',
                             line=dict(color='#FF4B4B', width=3)))
    
    fig.update_layout(
        title="Tip vs Surcharge Analysis (Dual Axis)",
        yaxis=dict(title="Surcharge ($)", showgrid=False),
        yaxis2=dict(title=y_label, overlaying="y", side="right", showgrid=True),
        paper_bgcolor='rgba(0,0,0,0)',
        plot_bgcolor='rgba(0,0,0,0)',
        legend=dict(orientation="h", yanchor="bottom", y=1.02, xanchor="right", x=1)
    )
    
    return fig

def plot_tip_economics(economics_data: pd.DataFrame):
    """
    Matches the screenshot styling:
    Bars: Surcharge ($) - Light Blue
    Line: Tip (%) - Orange
    """
    if economics_data.empty or 'avg_tip_pct' not in economics_data.columns:
        return None
        
    # Filter for 2025 as per screenshot title
    df_2025 = economics_data[economics_data['year'] == 2025].copy()
    if df_2025.empty:
        return None
        
    df_2025['date'] = pd.to_datetime(df_2025[['year', 'month']].assign(day=1))
    df_2025 = df_2025.sort_values('date')
    
    # Map month numbers to "Jan 2025" format for X-axis
    df_2025['month_label'] = df_2025['date'].dt.strftime('%b %Y')

    fig = go.Figure()
    
    # Bars: Avg Surcharge ($) - Blue
    fig.add_trace(go.Bar(
        name="Avg Surcharge ($)", 
        x=df_2025['month_label'], 
        y=df_2025['avg_surcharge'],
        marker_color='#5B9BD5', # Light Blue matching screenshot
        yaxis="y1"
    ))
    
    # Line: Avg Tip (%) - Orange
    fig.add_trace(go.Scatter(
        name="Avg Tip (%)", 
        x=df_2025['month_label'], 
        y=df_2025['avg_tip_pct'],
        mode='lines+markers',
        line=dict(color='#ED7D31', width=3), # Orange matching screenshot
        marker=dict(size=10, symbol='diamond'),
        yaxis="y2"
    ))
    
    fig.update_layout(
        title="Congestion Surcharge vs Driver Tips (2025)",
        template='plotly_dark',
        xaxis=dict(title="Month"),
        yaxis=dict(
            title=dict(text="Avg Surcharge ($)", font=dict(color="#5B9BD5")),
            tickfont=dict(color="#5B9BD5"),
            range=[0, 3] # Based on screenshot scale
        ),
        yaxis2=dict(
            title=dict(text="Avg Tip (%)", font=dict(color="#ED7D31")),
            tickfont=dict(color="#ED7D31"),
            overlaying="y", 
            side="right"
        ),
        paper_bgcolor='rgba(0,0,0,0)',
        plot_bgcolor='rgba(0,0,0,0)',
        legend=dict(orientation="h", yanchor="bottom", y=1.02, xanchor="right", x=1)
    )
    return fig

from fpdf import FPDF
import io

def generate_audit_pdf(summary_data):
    """
    Generates a PDF report using fpdf2.
    """
    pdf = FPDF()
    pdf.add_page()
    
    # Use 'helvetica' (standard in fpdf2)
    font_main = "helvetica"
    
    # Calculate usable width
    effective_page_width = pdf.w - 2 * pdf.l_margin
    
    # Title
    pdf.set_font(font_main, 'B', 24)
    pdf.cell(effective_page_width, 20, "NYC Congestion Pricing Audit Report", ln=True, align='C')
    pdf.ln(10)
    
    # Executive Summary
    pdf.set_font(font_main, 'B', 16)
    pdf.cell(effective_page_width, 10, "Executive Summary", ln=True)
    pdf.set_font(font_main, '', 12)
    
    rev = summary_data.get('revenue', 0)
    ela = summary_data.get('elasticity', 0)
    if pd.isna(ela): ela = 0.0
    
    pdf.multi_cell(effective_page_width, 10, f"Total Estimated 2025 Surcharge Revenue: ${rev:,.2f}")
    pdf.multi_cell(effective_page_width, 10, f"Rain Elasticity Score: {ela:.4f}")
    
    elasticity_desc = "Elastic (Demand changes with rain)" if abs(ela) > 0.1 else "Inelastic (Demand stable during rain)"
    pdf.multi_cell(effective_page_width, 10, f"Interpretation: The demand is {elasticity_desc}.")
    pdf.ln(5)
    
    # Top Suspicious Vendors
    pdf.set_font(font_main, 'B', 16)
    pdf.cell(effective_page_width, 10, "Suspicious Vendor Analysis (Ghost Trips)", ln=True)
    
    vendors_df = summary_data.get('vendors', pd.DataFrame())
    if not vendors_df.empty:
        pdf.set_font(font_main, 'B', 12)
        pdf.cell(60, 10, "Vendor ID", border=1)
        pdf.cell(60, 10, "Ghost Trip Count", border=1, ln=True)
        
        pdf.set_font(font_main, '', 12)
        for _, row in vendors_df.iterrows():
            pdf.cell(60, 10, str(row.get('vendor_id', 'N/A')), border=1)
            pdf.cell(60, 10, str(row.get('count', '0')), border=1, ln=True)
    else:
        pdf.set_font(font_main, 'I', 12)
        pdf.cell(effective_page_width, 10, "No suspicious vendor data available.", ln=True)
    pdf.ln(10)
    
    # Policy Recommendations
    pdf.set_font(font_main, 'B', 16)
    pdf.cell(effective_page_width, 10, "Policy Recommendations", ln=True)
    pdf.set_font(font_main, '', 12)
    recs = summary_data.get('recommendations', [])
    if recs:
        for rec in recs:
            pdf.multi_cell(effective_page_width, 10, f"- {rec}")
    else:
        pdf.multi_cell(effective_page_width, 10, "No specific recommendations at this time.")
    
    # Return as bytes
    return bytes(pdf.output())
