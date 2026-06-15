import uvicorn
import os
import sys
from dotenv import load_dotenv

# Load environment variables from .env file
load_dotenv()

# Ensure the 'src' directory is in the path so we can import modules
sys.path.append(os.path.dirname(__file__))

if __name__ == "__main__":
    # Safe startup diagnostics (no full secrets).
    key_tail = (os.getenv("OPENAI_API_KEY") or "")[-4:]
    print(
        "OPENAI env -> "
        f"key_tail={key_tail or 'missing'}, "
        f"project={os.getenv('OPENAI_PROJECT') or 'unset'}, "
        f"org={os.getenv('OPENAI_ORG') or 'unset'}, "
        f"base_url={os.getenv('OPENAI_BASE_URL') or 'unset'}"
    )
    # Import app here after sys.path update
    from app import app
    uvicorn.run(app, host="0.0.0.0", port=8000)
