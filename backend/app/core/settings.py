from pydantic_settings import BaseSettings


class Settings(BaseSettings):
    PROJECT_NAME: str = "MOM AI"
    ENV: str = "dev"
    TESTING: bool = False
    API_V1_PREFIX: str = "/api/v1"
    DATABASE_URL: str = "sqlite+aiosqlite:///./mom_dev.db"
    # JWT defaults for tests
    JWT_SECRET_KEY: str = "test-secret"
    JWT_ALGORITHM: str = "HS256"
    JWT_ACCESS_TOKEN_EXPIRE_MINUTES: int = 60
    BACKEND_CORS_ORIGINS: str = "http://localhost:3000,http://localhost"
    AI_SERVICE_URL: str = "http://ai-service:9001"
    STT_SERVICE_URL: str = "http://stt-service:9002"

    # Webhook secrets / tokens (optional in dev)
    ZOOM_WEBHOOK_SECRET_TOKEN: str | None = None
    GOOGLE_WEBHOOK_SECRET_TOKEN: str | None = None
    TEAMS_WEBHOOK_SECRET_TOKEN: str | None = None

    # OAuth credentials for Zoom integrations
    ZOOM_CLIENT_ID: str | None = None
    ZOOM_CLIENT_SECRET: str | None = None
    # The redirect URI Zoom will call back after auth (set to your API base + /api/v1/integrations/zoom/callback)
    ZOOM_OAUTH_REDIRECT_URI: str | None = None

    # Default owner for auto-created meetings from integrations
    INTEGRATION_DEFAULT_OWNER_EMAIL: str | None = None

    class Config:
        env_file = ".env"


settings = Settings()
