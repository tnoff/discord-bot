'''
Request bodies for the broker's bundle routes added for #1356.

The search pod, not the commands pod, now learns how many tracks a `!play` expands to, and whether it
could be expanded at all, so it reports both to the broker, which owns the bundle.
'''
from pydantic import BaseModel, Field


class SetBundleTotalRequest(BaseModel):
    '''How many tracks the bundle will receive.'''
    total: int = Field(ge=0, description='Number of tracks that will be registered on the bundle')


class BundleInputFailureRequest(BaseModel):
    '''Why the input behind a bundle could not be expanded.'''
    message: str = Field(description='What to tell the user in the bundle\'s channel')
