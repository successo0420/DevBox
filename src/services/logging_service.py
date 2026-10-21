import re
from typing import List, Dict, Optional, Generator
from clients.docker_client import DockerClient

# Regex patterns to automatically redact tokens, passwords, and keys before sending to phone or Ollama
SECRET_PATTERNS = [
    (re.compile(r"(?i)(password|passwd|pwd|secret|token|api_key|authorization)([\s:=]+['\"]?)([^\s'\"]+)"), r"\1\2[REDACTED]"),
    (re.compile(r"postgresql(\+\w+)?://[^:]+:([^@]+)@"), r"postgresql\1://user:[REDACTED]@"),
    (re.compile(r"redis://:([^@]+)@"), r"redis://:[REDACTED]@"),
]

LOG_LEVEL_REGEX = re.compile(r"\b(DEBUG|INFO|WARN|WARNING|ERROR|CRITICAL|FATAL)\b", re.IGNORECASE)

class LogService:
    @staticmethod
    def redact_secrets(line: str) -> str:
        for pattern, replacement in SECRET_PATTERNS:
            line = pattern.sub(replacement, line)
        return line

    @staticmethod
    def parse_log_line(raw_line: str) -> Dict[str, str]:
        """Splits Docker's RFC3339 timestamp from the message and detects severity."""
        clean_line = LogService.redact_secrets(raw_line.strip())
        parts = clean_line.split(" ", 1)
        
        timestamp = parts[0] if len(parts) > 1 and "T" in parts[0] else ""
        message = parts[1] if timestamp else clean_line

        level_match = LOG_LEVEL_REGEX.search(message)
        level = level_match.group(1).upper() if level_match else "INFO"
        if level == "WARNING":
            level = "WARN"

        return {
            "timestamp": timestamp,
            "level": level,
            "message": message
        }

    @classmethod
    def get_structured_logs(
        cls,
        docker_client: DockerClient,
        container_id: str,
        tail: int = 200,
        level_filter: Optional[str] = None,
        search_query: Optional[str] = None
    ) -> List[Dict[str, str]]:
        """Fetches, redacts, and filters bounded container logs."""
        raw_logs = docker_client.get_bounded_logs(container_id, tail=tail)
        parsed_entries = []

        for line in raw_logs.splitlines():
            if not line.strip():
                continue
            entry = cls.parse_log_line(line)

            if level_filter and entry["level"] != level_filter.upper():
                continue
            if search_query and search_query.lower() not in entry["message"].lower():
                continue

            parsed_entries.append(entry)

        return parsed_entries

    @classmethod
    def stream_container_logs(
        cls,
        docker_client: DockerClient,
        container_id: str
    ) -> Generator[str, None, None]:
        """Streams live logs via Server-Sent Events (SSE) for the Android app."""
        container = docker_client.client.containers.get(container_id)
        for line in container.logs(stream=True, follow=True, tail=50, timestamps=True):
            decoded = line.decode("utf-8", errors="replace").strip()
            if decoded:
                safe_line = cls.redact_secrets(decoded)
                yield f"data: {safe_line}\n\n"