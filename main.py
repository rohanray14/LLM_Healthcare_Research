import sys
import os
sys.path.insert(0, os.path.join(os.path.dirname(__file__), "review_apps", "expert_review_app"))
from app import app

if __name__ == "__main__":
    port = int(os.environ.get("PORT", 5001))
    app.run(host="0.0.0.0", port=port)
