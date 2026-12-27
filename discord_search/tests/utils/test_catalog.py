'''The catalog a provider expansion returns.'''
import pytest
from pydantic import ValidationError

from discord_search.utils.catalog import CatalogItem, CatalogResponse


def test_catalog_response_defaults_and_round_trip():
    '''An empty catalog has no items; a populated one survives a JSON round trip'''
    assert not CatalogResponse().items
    assert CatalogResponse().collection_name is None
    catalog = CatalogResponse(items=[CatalogItem(search_string='a - b', title='B')], collection_name='mix')
    assert CatalogResponse.model_validate_json(catalog.model_dump_json()) == catalog


def test_catalog_item_requires_a_search_string():
    '''Validation rejects an item with no search string'''
    with pytest.raises(ValidationError):
        CatalogItem.model_validate({'title': 'only a title'})
