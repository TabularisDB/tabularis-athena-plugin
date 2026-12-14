"""Settings and SDK access for an explicitly selected Athena connection."""
from contextlib import closing
from dataclasses import dataclass, field
from hashlib import sha256
import json

import boto3
from botocore.config import Config

AWS_CONFIG = Config(
    connect_timeout=3, read_timeout=8,
    retries={"mode": "standard", "total_max_attempts": 2},
)


class ConnectionSettingsError(ValueError):
    """An incomplete or invalid Athena configuration."""


@dataclass(frozen=True)
class Connection:
    profile: str
    region: str
    workgroup: str
    catalog: str
    database: str
    access_key_id: str = field(default="", repr=False)
    secret_access_key: str = field(default="", repr=False)
    session_token: str = field(default="", repr=False)

    @classmethod
    def from_rpc(cls, params, *, require_database=True, require_workgroup=True):
        connection = params.get("params")
        extra = connection.get("extra") if isinstance(connection, dict) else None
        if not isinstance(extra, dict):
            raise ConnectionSettingsError("Configure the AWS credentials, region, workgroup, catalog and database.")

        def text(key):
            value = extra.get(key)
            if value is not None and not isinstance(value, str):
                raise ConnectionSettingsError(f"{key.replace('_', ' ').capitalize()} must be text.")
            return (value or "").strip()

        values = {key: text(key) for key in ("region", "workgroup", "catalog", "database")}
        identity = text("aws_identity") or "profile"
        if identity == "profile":
            values["profile"] = text("profile")
            if not values["profile"]:
                raise ConnectionSettingsError("A named AWS profile is required.")
        elif identity == "access_keys":
            values["profile"] = ""
            values.update({key: text(key) for key in ("access_key_id", "secret_access_key", "session_token")})
            if not values["access_key_id"] or not values["secret_access_key"]:
                raise ConnectionSettingsError("The AWS access key ID and secret access key are required.")
            if values["access_key_id"].startswith("ASIA") and not values["session_token"]:
                raise ConnectionSettingsError("Temporary STS credentials require an AWS session token.")
        else:
            raise ConnectionSettingsError("Select an AWS profile or access keys.")

        values["catalog"] = values["catalog"] or "AwsDataCatalog"
        database = connection.get("database")
        if isinstance(database, list):
            database = next((name for name in database if isinstance(name, str) and name.strip()), None)
        # A schema-less Tabularis driver receives the sidebar database in schema.
        for selected in (params.get("schema"), database):
            if isinstance(selected, str) and selected.strip():
                values["database"] = selected.strip()
                break
        if require_workgroup and (not values["region"] or not values["workgroup"]):
            raise ConnectionSettingsError("AWS region and workgroup are required.")
        if not values["region"]:
            raise ConnectionSettingsError("An AWS region is required.")
        if require_database and not values["database"]:
            raise ConnectionSettingsError("An Athena database is required.")
        return cls(**values)

    def session(self, session_factory=None):
        factory = session_factory or boto3.Session
        if self.profile:
            return factory(profile_name=self.profile, region_name=self.region)
        return factory(region_name=self.region, aws_access_key_id=self.access_key_id,
                       aws_secret_access_key=self.secret_access_key,
                       aws_session_token=self.session_token or None)

    def client(self, session_factory=None):
        return closing(self.session(session_factory).client("athena", config=AWS_CONFIG))

    def result_scope(self):
        """Identify the connection that owns a result without retaining its credentials."""
        identity = self.profile
        if not identity:
            encoded = json.dumps((self.access_key_id, self.secret_access_key, self.session_token)).encode()
            identity = sha256(encoded).hexdigest()
        return (bool(self.profile), identity, self.region, self.workgroup, self.catalog, self.database)

    def verify(self, session_factory=None):
        with self.client(session_factory) as client:
            response = client.get_work_group(WorkGroup=self.workgroup)
            if response["WorkGroup"]["State"] != "ENABLED":
                raise ConnectionSettingsError("The selected Athena workgroup is disabled.")
            client.get_database(CatalogName=self.catalog, DatabaseName=self.database,
                                WorkGroup=self.workgroup)
