"""A3 visual identity; only styles the application's Streamlit shell."""
PRIMARY_BLUE = '#2563eb'
SECONDARY_BLUE = '#38bdf8'
LIGHT_BLUE = '#93c5fd'
DARK_BACKGROUND = '#111827'

CUSTOM_CSS = """
<style>
    .block-container {max-width: 1400px; padding-top: 2rem; padding-bottom: 3rem;}
    [data-testid="stSidebar"] .block-container {padding-top: 2rem;}
    [data-testid="stSidebar"] [data-testid="stPageLink"] a {border-radius: 8px; padding: .65rem .8rem;}
    [data-testid="stMetric"] {border: 1px solid rgba(127,127,127,.24); border-radius: 12px; padding: .9rem 1rem;}
    [data-testid="stMetricLabel"] {font-weight: 600;}
    [data-testid="stMetricValue"] {font-weight: 650;}
    h1 {letter-spacing: -.045em;}
    h2,h3 {letter-spacing: -.02em;}
    [data-testid="stButton"] button {border-radius: 8px; min-height: 2.65rem;}
    [data-testid="stDataFrame"] {border-radius: 10px; overflow: hidden;}
    .editor-square {width:100%; height:400px; border:1px solid #444; border-radius:8px;}
</style>
"""
