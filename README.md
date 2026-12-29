# Red-RedditTG

This branch contains a sanitized snapshot of Red-RedditTG at commit `66849126c668bf38271c5955939ddcf5c06c62fb`. Its original `.env`, hard-coded Reddit credentials, and history-rewriting `cleanup.sh` are excluded. RedditHoard remains on the default `main` branch.

## Setup

1. Install the dependencies in `requirements.txt` and provide a MongoDB instance.
2. Copy `.env.example` to `.env` in this directory and fill in the values. Use fresh Reddit credentials.
3. Run `python sub.py` from this directory for the joined-subreddit polling loop. The separate `main.py` is a one-off fetch for its configured subreddit.

The snapshot preserves the original implementation, including its limitations: `sub.py` detects Reddit-hosted video and GIF URLs but does not upload them, and gallery deduplication may not work correctly. Review and test the scripts before use.
