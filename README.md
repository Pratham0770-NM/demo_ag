# Agro Tech API

The FastAPI backend serves the dashboard and stores accounts, role-specific profiles, produce listings and listing media, soil analyses, agent runs, and chat history in SQLite.

## Run locally

```powershell
py -m venv .venv
.\.venv\Scripts\Activate.ps1
pip install -r requirements.txt
python -m uvicorn backend.main:app --reload --port 8010
```

Open <http://127.0.0.1:8010>. API documentation is available at <http://127.0.0.1:8010/docs>. You can also use VS Code Live Server on `localhost` or `127.0.0.1`; the page sends API requests to port 8010.

The SQLite database is created at `backend/agro.db` on first startup. Set `AGRO_DATABASE_PATH` to use a different file. Existing SQLite databases receive additive schema migrations on startup, and users are migrated to role-specific profile records; existing account IDs and password hashes are retained.
Registration and login are handled by the backend. Passwords are hashed; the browser holds a session token until logout or session expiry. Registration email addresses are unique across both roles.

Farmer and buyer directory routes expose registered profile and contact details only to authenticated users in the opposite role portal. Profile updates and deletion are limited to the owning account. Chat history is scoped to the signed-in user and role.

Profile photos are stored in the account's SQLite profile record as PNG, JPEG, or WebP data URLs (maximum upload size: 2 MB) and are returned in opposite-role directory records.

Profile detail pages show the contact/location and role-specific profile information to signed-in users in the opposite portal. Owners can edit their own profile and photo. Farmer produce listings are stored in SQLite and are visible in the buyer marketplace and profile details. Each listing supports 2–3 PNG/JPEG/WebP photos (up to 3 MB each) and optionally one MP4/WebM video (up to 8 MB); combined media is limited to 16 MB. Photos and video are stored as SQLite BLOBs.

The market-price pages query the official data.gov.in Agmarknet dataset through the backend. Set `AGMARKNET_API_KEY` in the backend process environment; the key is never entered in or sent from the browser. For PowerShell, set `$env:AGMARKNET_API_KEY = "<your data.gov.in key>"` before starting FastAPI. Restart the backend after changing the environment. Responses are cached for five minutes. If the key or official service is unavailable, the pages show an explicit error and do not show sample prices. The source does not provide a historical trend in this integration.

The English/Kannada agriculture chatbots use the signed-in profile's crop and location as context, use SQLite marketplace listings for buyer sourcing questions, and query the official market feed for price questions when configured. They provide general guidance, not a crop-specific diagnosis or a substitute for current local extension advice. Weather forecasts and live government-scheme eligibility are not connected.

Soil analyses, agent runs, conversations, chat messages, listings, and listing media are stored per signed-in account. Existing profile/account tables and SQLite records are preserved; the new listing tables are created additively. Do not expose this prototype publicly without production security review, HTTPS, and abuse controls.

## API

- `GET /api/health` and `GET /api/agents`
- `POST /api/auth/register`, `POST /api/auth/login`, `GET /api/auth/me`, `PUT /api/auth/profile`, `POST /api/auth/logout`
- `POST /api/register/farmer`, `POST /api/register/buyer`, `GET /api/profile`
- `GET/PUT/DELETE /api/farmers/{farmer_id}` and `GET/PUT/DELETE /api/buyers/{buyer_id}`; list routes accept `search`, `district`, `village`, and `crop` filters
- `GET /api/profiles/farmer` and `GET /api/profiles/buyer` (signed-in opposite-role directory)
- `GET/POST /api/listings`, `GET/PUT/DELETE /api/listings/{listing_id}` (signed-in marketplace; create/update/delete are farmer-owner only)
- `GET /api/market/prices?state=...&district=...&market=...&crop=...` (official data.gov.in proxy; server-side API key required)
- `POST /api/soil/analyze` and `GET /api/soil/history` (signed-in account)
- `POST /api/agents/{agent_id}/run`, `POST /api/chat`, and `GET /api/chat/history?role=farmer|buyer` (role-checked, signed-in chat)

Agent outputs are explicitly marked where they use sample data or simple heuristics. Image classification, live mandi feeds, weather forecasts, supplier verification, shipment tracking, and live order management are not connected. Soil results are screening guidance, not a laboratory diagnosis or fertilizer prescription.
