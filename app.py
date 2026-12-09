from flask import Flask
from flask_cors import CORS
import logging
import os

from config import get_config
from api.routes import create_api
from loki_logger import configure_app_logging
from models.database import initialize_database

def create_app(config_name: str = None) -> Flask:
    """Application factory function"""
    
    # Create Flask app
    app = Flask(__name__)
    
    # Load configuration
    config = get_config(config_name)
    app.config.from_object(config)
    
    # Setup CORS
    CORS(app, resources={
        r"/api/*": {
            "origins": ["http://localhost:3000", "http://localhost:8080", "http://localhost:3001"],
            "methods": ["GET", "POST", "PUT", "DELETE", "OPTIONS"],
            "allow_headers": ["Content-Type", "Authorization"]
        },
        r"/docs/*": {
            "origins": ["http://localhost:3000", "http://localhost:8080", "http://localhost:3001"],
            "methods": ["GET"],
            "allow_headers": ["Content-Type"]
        }
    })
    
    # Setup logging
    setup_logging(app, config)
    # Initialize database tables
    initialize_database()
    
    api = create_api()
    # Initialize Flask-RESTX API
    api.init_app(app)
    
    # Root route
    @app.route('/')
    def index():
        return {
            "service": config.APP_TITLE,
            "version": config.APP_VERSION,
            "documentation": f"{config.API_DOCS_PATH}/",
            "health": "/health",
            "endpoints": {
                "health": "GET /health",
                "api_health": "GET /api/v1/health",
                "start_scan": "POST /api/v1/scan/start",
                "scan_status": "GET /api/v1/scan/{scan_id}/status",
                "pause_scan": "POST /api/v1/scan/{scan_id}/pause",
                "resume_scan": "POST /api/v1/scan/{scan_id}/resume",
                "cancel_scan": "POST /api/v1/scan/{scan_id}/cancel",
                "list_scans": "GET /api/v1/scan/list",
                "scan_results": "GET /api/v1/results/{scan_id}/result",
                "pipeline_info": "GET /api/v1/pipeline/info",
                "cleanup": "POST /api/v1/maintenance/cleanup"
            }
        }

    @app.route('/health')
    @app.route('/api/health')
    def health_alias():
        """Root and /api/health aliases for Docker and Task 3.4 health checks."""
        from datetime import datetime, timezone
        from models.database import check_database_health
        db_health = check_database_health()
        is_healthy = bool(isinstance(db_health, dict) and db_health.get('healthy'))
        payload = {
            "status": "healthy" if is_healthy else "unhealthy",
            "timestamp": datetime.now(timezone.utc).isoformat(),
            "service": config.DLT_PIPELINE_NAME,
            "pipeline": {
                "pipeline_name": config.DLT_PIPELINE_NAME,
                "destination_type": "postgres",
                "source_type": "hubspot_deals",
                "database_health": db_health,
                "supports_checkpoints": True,
            },
        }
        return payload, (200 if is_healthy else 503)
    
    return app


def setup_logging(app: Flask, config):
    """Setup application logging"""
    
    # Configure basic logging
    logging.basicConfig(
        level=getattr(logging, config.LOG_LEVEL),
        format=config.LOG_FORMAT
    )
    
    # Setup Loki logging if enabled - ONLY ONCE
    if config.LOKI_ENABLED and not hasattr(app, '_loki_configured'):
        try:
            configure_app_logging(app)
            app._loki_configured = True  # Mark as configured
            app.logger.info("Loki logging enabled")
        except Exception as e:
            app.logger.warning(f"Failed to setup Loki logging: {e}")


# Create app instance (skip auto-init in testing mode so tests control DB lifecycle)
app = None if os.environ.get('FLASK_ENV') == 'testing' else create_app()


if __name__ == '__main__':
    port = int(os.environ.get('PORT', 5200))
    host = os.environ.get('HOST', '0.0.0.0')
    debug = os.environ.get('FLASK_DEBUG', 'False').lower() == 'true'
    
    app.run(host=host, port=port, debug=debug)
