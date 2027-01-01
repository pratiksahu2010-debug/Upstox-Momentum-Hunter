from pydantic_settings import BaseSettings, SettingsConfigDict

class Settings(BaseSettings):
    model_config = SettingsConfigDict(env_file=".env", extra="ignore")
    app_env: str = "development"
    log_level: str = "INFO"
    upstox_access_token: str = ""
    upstox_client_id: str = ""
    upstox_client_secret: str = ""
    upstox_redirect_uri: str = ""
    telegram_bot_token: str = ""
    telegram_chat_id: str = ""
    database_url: str = ""
    watchlist_limit: int = 100
    subscription_mode: str = "full"
    max_subscriptions: int = 1500
    stale_feed_seconds: int = 20
    signal_cooldown_minutes: int = 30
    min_signal_score: float = 70.0
    min_rr: float = 1.5
    max_extension_atr: float = 1.25
    min_relative_volume: float = 1.5
    max_spread_bps: float = 30.0
    market_open: str = "09:20"
    market_close: str = "15:20"
    enable_market_stream: bool = True

settings = Settings()
