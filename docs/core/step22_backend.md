# Step 22: FastAPI backend

Start the API with `uvicorn backend.main:app --reload`. Authentication endpoints are `POST /api/auth/signup`, `POST /api/auth/login`, and `GET /api/auth/me`; tower workflow endpoints are `GET /api/tower/alerts` and `PATCH /api/tower/alerts/{alert_id}/status`. `GET /api/health` is protected too.

Set `JWT_SECRET` in `.env` before starting. Passwords are bcrypt-hashed, login failures are locked after the configured threshold, and JWTs carry the team ID and role. Field users can access and update only their team's alerts; retention users can view all alerts; management users can view or update any alert. Status changes are limited to `OPEN -> ACKNOWLEDGED -> RESOLVED`, with `OPEN -> RESOLVED` also allowed, and are audited.

SQLite is the default. To use PostgreSQL, install the listed dependencies and change only `DATABASE_URL` in `.env` to a PostgreSQL connection URL.
