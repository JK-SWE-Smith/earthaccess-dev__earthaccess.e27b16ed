import requests
from typing_extensions import Any, List, Union

from cmr import CollectionQuery, GranuleQuery, ServiceQuery


def get_results(session: requests.Session, query: Union[CollectionQuery,
    GranuleQuery, ServiceQuery], limit: int=2000) ->List[Any]:
    """Get all results up to some limit, even if spanning multiple pages.

    ???+ Tip
        The default page size is 2000, if the supplied value is greater then the
        Search-After header will be used to iterate across multiple requests until
        either the limit has been reached or there are no more results.

    Parameters:
        limit: The number of results to return

    Returns:
        query results as a list

    Raises:
        RuntimeError: The CMR query failed.
    """
    results = []
    remaining = limit
    
    while remaining > 0:
        # Determine page size (max 2000 per request)
        page_size = min(remaining, 2000)
        
        # Apply limit to query
        current_query = query.limit(page_size)
        
        try:
            # Get results
            response = current_query.get(session)
        except Exception as e:
            raise RuntimeError(f"CMR query failed: {str(e)}")
        
        # Handle case where response is None or empty
        if not response:
            break
        
        # Add results to our list
        results.extend(response)
        remaining -= len(response)
        
        # Check if there are more results using Search-After header
        # The cmr library stores the last response in _last_response attribute
        search_after = None
        
        if hasattr(current_query, '_last_response'):
            last_response = current_query._last_response
            if last_response is not None:
                search_after = last_response.headers.get('CMR-Search-After')
        
        if search_after:
            # Update query with search_after for next page
            query = query.search_after(search_after)
        else:
            # No more results available
            break
    
    return results
