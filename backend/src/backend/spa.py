from starlette.exceptions import HTTPException
from starlette.responses import Response
from starlette.staticfiles import StaticFiles
from starlette.types import Scope


class SPAStaticFiles(StaticFiles):
    """Serves the built frontend, falling back to index.html for client-side routes."""

    async def get_response(self, path: str, scope: Scope) -> Response:
        try:
            response = await super().get_response(path, scope)
        except HTTPException as exc:
            if exc.status_code != 404 or path.startswith("api/"):
                raise
            response = await super().get_response("index.html", scope)
        # Bundle names contain a hash, but the pages naming them do not: always revalidate those,
        # otherwise browsers keep showing the old dashboard after a new build.
        if not path.startswith("assets/"):
            response.headers["Cache-Control"] = "no-cache"
        return response
