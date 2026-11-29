from typing import Annotated

from pydantic import Field, HttpUrl
from pydantic_settings import BaseSettings, SettingsConfigDict

PERCENT_SCALE = 100


class Settings(BaseSettings):
    monolith_url: HttpUrl
    movies_service_url: HttpUrl
    events_service_url: HttpUrl
    gradual_migration: bool = False
    movies_migration_percent: Annotated[int, Field(ge=0, le=PERCENT_SCALE)] = 0

    model_config = SettingsConfigDict(env_file='.env', extra='ignore', hide_input_in_errors=True)
