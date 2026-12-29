# RedditHoard

A scheduled pipeline that downloads Reddit media, uploads files to Telegram, and updates an analytics dashboard.

## Reddit credentials

Create a local `.env` with these keys (do not commit it):

```dotenv
CLIENT_ID=
CLIENT_SECRET=
USER_AGENT=
USERNAME=
PASSWORD=
```

For GitHub Actions, base64-encode the complete `.env` file and save the result as the repository Actions secret `REDDIT_ENV_BASE64`. The workflow decodes it into a temporary runner-local `.env` before running the scraper. For example, on Linux, run `base64 -w 0 .env` and store the output in the secret without sharing it.

For local runs, `python main.py` reads `.env` directly. Base64 is an encoding, not encryption; use GitHub Actions secrets to protect the encoded value.

## Telegram credentials

The uploader uses the existing Actions secrets `API_ID`, `API_HASH`, `BOT_TOKEN`, and `CHANNEL_ID`. For local use, provide these as environment variables before running `python tg.py`.
