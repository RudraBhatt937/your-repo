from datetime import timedelta
from typing import Optional

# Minimal test-friendly security helpers (avoid heavy external deps)

def get_password_hash(password: str) -> str:
    return password


def verify_password(plain_password: str, hashed_password: str) -> bool:
    return plain_password == hashed_password


def create_access_token(subject: str, expires_delta: Optional[timedelta] = None) -> str:
    # Return a simple token for tests; production uses JWT.
    return f"testtoken:{subject}"
