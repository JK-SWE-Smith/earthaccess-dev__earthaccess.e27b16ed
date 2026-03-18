from typing import Any, List
from uuid import uuid4

import importlib_resources

STATIC_FILES = ["iso_bootstrap4.0.0min.css", "styles.css"]


def _load_static_files() -> List[str]:
    """Load styles."""
    styles = []
    for filename in STATIC_FILES:
        file_content = importlib_resources.files(__package__).joinpath(filename).read_text()
        styles.append(file_content)
    return styles


def _repr_collection_html() -> str:
    return "<div></div>"


def _repr_granule_html(granule: Any) -> str:
    """Return HTML representation of a granule."""
    # Try to get common attributes from the granule
    granule_id = getattr(granule, 'id', None) or getattr(granule, 'granule_id', None) or str(granule)
    title = getattr(granule, 'title', None) or getattr(granule, 'name', None) or granule_id
    url = getattr(granule, 'url', None) or getattr(granule, 'href', None) or getattr(granule, 'link', None)
    size = getattr(granule, 'size', None)
    date = getattr(granule, 'date', None) or getattr(granule, 'timestamp', None) or getattr(granule, 'time', None)
    
    html_parts = ['<div class="granule">']
    
    if title:
        html_parts.append(f'<div class="granule-title">{title}</div>')
    
    if url:
        html_parts.append(f'<div class="granule-url"><a href="{url}">{url}</a></div>')
    
    if size:
        html_parts.append(f'<div class="granule-size">Size: {size}</div>')
    
    if date:
        html_parts.append(f'<div class="granule-date">Date: {date}</div>')
    
    html_parts.append('</div>')
    
    return ''.join(html_parts)
