from pydantic import BaseModel, ConfigDict
from typing import List, Optional
from datetime import datetime

class ServerRead(BaseModel):
    id: str
    name: str
    address: str
    connector_type: str
    enabled: bool
    status: str
    last_seen_at: Optional[datetime] = None

    model_config = ConfigDict(from_attributes=True)
    
class RestartRequest(BaseModel):
    container_id: str
    reason: str

    model_config = ConfigDict(from_attributes=True)
class ApplicationRead(BaseModel):
    id: str
    display_name: str
    management_mode: str
    repository: Optional[str] = None
    branch: str
    working_dir: str
    compose_path: str
    allowed_hosts: List[str]
    protected_containers: List[str]
    hostname_route: Optional[str] = None
    upstream_port: Optional[int] = None
    status: str = "unknown"
    last_seen_host: Optional[str] = None
    last_checked_at: Optional[datetime] = None

    model_config = ConfigDict(from_attributes=True)

class DeployRequest(BaseModel):
    application_id: str
    host_id: str
    requested_by: str = "android-app"

    model_config = ConfigDict(from_attributes=True)

class JobResponse(BaseModel):
    id: str
    type: str
    status: str
    progress: int
    error_summary: Optional[str] = None
    created_at: datetime

    model_config = ConfigDict(from_attributes=True)