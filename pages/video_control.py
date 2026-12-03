"""Compatibility alias: controls are centralized in the operational diagnosis."""
from pages.connectivity import render_connectivity_page


def render_video_control():
    render_connectivity_page()
