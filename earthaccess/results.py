import json
import uuid
from functools import cache
from typing import Any, Dict, List, Optional, Union

import requests

import earthaccess

from .formatters import _repr_granule_html
from .services import DataServices


@cache
def _citation(*, doi: str, format: str, language: str) -> str:
    response = requests.get(
        "https://citation.doi.org/format",
        params={"doi": doi, "style": format, "lang": language},
    )
    response.raise_for_status()
    return response.text


class CustomDict(dict):
    _basic_umm_fields_: List = []
    _basic_meta_fields_: List = []

    def __init__(
        self,
        collection: Dict[str, Any],
        fields: Optional[List[str]] = None,
        cloud_hosted: bool = False,
    ):
        super().__init__(collection)
        self.cloud_hosted = cloud_hosted
        self.uuid = str(uuid.uuid4())

        self.render_dict: Any
        if fields is None:
            self.render_dict = self
        elif fields[0] == "basic":
            self.render_dict = self._filter_fields_(self._basic_umm_fields_)
        else:
            self.render_dict = self._filter_fields_(fields)

    def _filter_fields_(self, fields: List[str]) -> Dict[str, Any]:
        filtered_dict = {
            "umm": dict(
                (field, self["umm"][field]) for field in fields if field in self["umm"]
            )
        }
        basic_dict = {
            "meta": dict(
                (field, self["meta"][field])
                for field in self._basic_meta_fields_
                if field in self["meta"]
            )
        }
        basic_dict.update(filtered_dict)
        return basic_dict

    def _filter_related_links(self, filter: str) -> List[str]:
        """Filter RelatedUrls from the UMM fields on CMR."""
        matched_links: List = []
        if "RelatedUrls" in self["umm"]:
            for link in self["umm"]["RelatedUrls"]:
                if link["Type"] == filter:
                    matched_links.append(link["URL"])
        return matched_links


class DataCollection(CustomDict):
    """Dictionary-like object to represent a data collection from CMR."""

    _basic_meta_fields_ = [
        "concept-id",
        "granule-count",
        "provider-id",
    ]

    _basic_umm_fields_ = [
        "ShortName",
        "Abstract",
        "SpatialExtent",
        "TemporalExtents",
        "DataCenters",
        "RelatedUrls",
        "ArchiveAndDistributionInformation",
        "DirectDistributionInformation",
    ]

    def summary(self) -> Dict[str, Any]:
        """Summary containing short_name, concept-id, file-type, and cloud-info (if cloud-hosted).

        Returns:
            A summary of the collection metadata.
        """
        # we can print only the concept-id

        summary_dict: Dict[str, Any]
        summary_dict = {
            "short-name": self.get_umm("ShortName"),
            "concept-id": self.concept_id(),
            "version": self.version(),
            "file-type": self.data_type(),
            "get-data": self.get_data(),
        }
        if "Region" in self.s3_bucket():
            summary_dict["cloud-info"] = self.s3_bucket()
        return summary_dict

    def get_umm(self, umm_field: str) -> Union[str, Dict[str, Any]]:
        """Placeholder.

        Parameters:
            umm_field: Valid UMM item, i.e. `TemporalExtent`.

        Returns:
            The value of a given field inside the UMM (Unified Metadata Model).
        """
        return self["umm"].get(umm_field, "")

    def doi(self) -> str | None:
        """Retrieve the Digital Object Identifier (DOI) for this collection.

        Returns:
            This collection's DOI information, or `None`, if it has none.
        """
        doi = self["umm"].get("DOI", {})
        if isinstance(doi, dict):
            return doi.get("DOI", None)
        return None

    def citation(self, *, format: str, language: str) -> str | None:
        """Fetch a formatted citation for this collection using its DOI.

        Parameters:
            format: Citation format style (e.g., 'apa', 'bibtex', 'ris').
                 For a full list of valid formats, visit <https://citation.doi.org/>
            language: Language code (e.g., 'en-US').
                 For a full list of valid language codes, visit <https://citation.doi.org/>

        Returns:
             The formatted citation as a string, or `None`, if this collection does not have a DOI.

        Raises:
             requests.RequestException: if fetching citation information from citations.doi.org failed.
        """
        return (
            None
            if not (doi := self.doi())
            else _citation(doi=doi, format=format, language=language)
        )

    def concept_id(self) -> str:
        """Placeholder.

        Returns:
            A collection's `concept_id`.This id is the most relevant search field on granule queries.
        """
        return self["meta"]["concept-id"]

    def data_type(self) -> str:
        """Placeholder.

        Returns:
            The collection data type, i.e. HDF5, CSV etc., if available.
        """
        return str(
            self["umm"]
            .get("ArchiveAndDistributionInformation", {})
            .get("FileDistributionInformation", "")
        )

    def version(self) -> str:
        """Placeholder.

        Returns:
            The collection's version.
        """
        return self["umm"].get("Version", "")

    def abstract(self) -> str:
        """Placeholder.

        Returns:
            The abstract of a collection.
        """
        return self["umm"].get("Abstract", "")

    def landing_page(self) -> str:
        """Placeholder.

        Returns:
            The first landing page for the collection (can be many), if available.
        """
        links = self._filter_related_links("LANDING PAGE")
        return links[0] if len(links) > 0 else ""

    def get_data(self) -> List[str]:
        """Placeholder.

        Returns:
            The GET DATA links (usually a landing page link, a DAAC portal, or an FTP location).
        """
        return self._filter_related_links("GET DATA")

    def s3_bucket(self) -> Dict[str, Any]:
        """Placeholder.

        Returns:
            The S3 bucket information if the collection has it (**cloud hosted collections only**).
        """
        return self["umm"].get("DirectDistributionInformation", {})

    def services(self) -> Dict[Any, List[Dict[str, Any]]]:
        """Return list of services available for this collection."""
        services = self.get("meta", {}).get("associations", {}).get("services", [])
        queries = (
            DataServices(auth=earthaccess.__auth__).parameters(concept_id=service)
            for service in services
        )

        return {service: query.get_all() for service, query in zip(services, queries)}

    def __repr__(self) -> str:
        return json.dumps(
            self.render_dict, sort_keys=False, indent=2, separators=(",", ": ")
        )


class DataGranule(CustomDict):
    """Dictionary-like object to represent a granule from CMR."""
    _basic_meta_fields_ = ['concept-id', 'provider-id']
    _basic_umm_fields_ = ['GranuleUR', 'SpatialExtent', 'TemporalExtent',
        'RelatedUrls', 'DataGranule']

    def __init__(self, collection: Dict[str, Any], fields: Optional[List[
        str]]=None, cloud_hosted: bool=False):
        """Initialize a DataGranule object.
        
        Parameters:
            collection: The granule metadata dictionary.
            fields: Optional list of fields to include in the render_dict.
            cloud_hosted: Whether the granule is cloud-hosted.
        """
        super().__init__(collection, fields, cloud_hosted)

    def __repr__(self) ->str:
        """Returns:
            A basic representation of a data granule.
        """
        return json.dumps(
            self.render_dict, sort_keys=False, indent=2, separators=(",", ": ")
        )

    def _repr_html_(self) ->str:
        """Returns:
            A rich representation for a data granule if we are in a Jupyter notebook.
        """
        return _repr_granule_html(self)

    def __hash__(self) ->int:
        """Returns:
            A hash value for this granule based on its concept-id.
        """
        return hash(self["meta"]["concept-id"])

    def get_s3_credentials_endpoint(self) ->Union[str, None]:
        """Returns:
            The S3 credentials endpoint URL if available, None otherwise.
        """
        links = self._filter_related_links("S3 CREDENTIALS")
        return links[0] if links else None

    def size(self) ->float:
        """Returns:
            The total size for the granule in MB.
        """
        data_granule = self.get_umm("DataGranule")
        if isinstance(data_granule, dict) and "Size" in data_granule:
            return float(data_granule["Size"])
        return 0.0

    def _derive_s3_link(self, links: List[str]) ->List[str]:
        """Derive S3 links from a list of URLs.
        
        Parameters:
            links: List of URLs to filter.
            
        Returns:
            List of S3 links (s3:// URLs).
        """
        return [link for link in links if link.startswith("s3://")]

    def data_links(self, access: Optional[str]=None, in_region: bool=False
        ) ->List[str]:
        """Returns the data links from a granule.

        Parameters:
            access: direct or external.
                Direct means in-region access for cloud-hosted collections.
            in_region: True if we are running in us-west-2.
                It is meant for the store class.

        Returns:
            The data links for the requested access type.
        """
        links = self._filter_related_links("GET DATA")
        
        if access == "direct" and in_region and self.cloud_hosted:
            # For in-region direct access, return S3 links
            return self._derive_s3_link(links)
        elif access == "external":
            # For external access, filter out S3 links
            return [link for link in links if not link.startswith("s3://")]
        
        return links

    def dataviz_links(self) ->List[str]:
        """Returns:
            The data visualization links, usually the browse images.
        """
        return self._filter_related_links("GET DATA VISUALIZATION")

    @property
    def __geo_interface__(self) ->dict[str, object]:
        """A GeoJSON representation of this granule.

        This granule must contain a `dict` value at the path
        `self["umm"]["SpatialExtent"]["HorizontalSpatialDomain"]["Geometry"]`.
        It is assumed that the `dict` contains only a single key-value pair,
        and this property is the result of converting the value of that pair
        into an equivalent GeoJSON structure, depending on the key, as follows:

        |Key                   |Value converted to GeoJSON|
        |:---------------------|:-------------------------|
        |`"Lines"`             |`"MultiLineString"`       |
        |`"Points"`            |`"MultiPoint"`            |
        |`"BoundingRectangles"`|`"MultiPolygon"`          |
        |`"GPolygons"`         |`"MultiPolygon"`          |

        Raises:
            ValueError: If this granule does not contain a value at the path
                `self["umm"]["SpatialExtent"]["HorizontalSpatialDomain"]["Geometry"]`,
                or the value there is not a `dict` containing a value for one of
                `"Points"`, `"Lines"`, `"BoundingRectangles"`, or `"GPolygons"`.

        See Also:
            - [`__geo_interface__` Specification](https://gist.github.com/sgillies/2217756)
            - [NASA UMM-G JSON Schema](https://git.earthdata.nasa.gov/projects/EMFD/repos/unified-metadata-model/browse/granule/v1.6.6/umm-g-json-schema.json)
            - [The GeoJSON Format](https://datatracker.ietf.org/doc/html/rfc7946)
        """
        geometry = self.get_umm("SpatialExtent")
        if not isinstance(geometry, dict):
            raise ValueError(
                "Granule does not contain a valid SpatialExtent"
            )
        
        geometry = geometry.get("HorizontalSpatialDomain", {}).get("Geometry", {})
        
        if not isinstance(geometry, dict):
            raise ValueError(
                "Granule does not contain a valid Geometry at "
                "umm.SpatialExtent.HorizontalSpatialDomain.Geometry"
            )
        
        # Check which geometry type exists and convert to GeoJSON
        if "Points" in geometry:
            return {"type": "MultiPoint", "coordinates": geometry["Points"]}
        elif "Lines" in geometry:
            return {"type": "MultiLineString", "coordinates": geometry["Lines"]}
        elif "BoundingRectangles" in geometry:
            return {"type": "MultiPolygon", "coordinates": geometry["BoundingRectangles"]}
        elif "GPolygons" in geometry:
            return {"type": "MultiPolygon", "coordinates": geometry["GPolygons"]}
        
        raise ValueError(
            "Geometry does not contain Points, Lines, BoundingRectangles, or GPolygons"
        )
