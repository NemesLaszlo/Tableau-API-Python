"""Signing in and out."""

from __future__ import annotations

from ..attributes import ApiVersionAttribute, OnPremiseOnlyAttribute
from ..models.tableau_session import TableauSession
from ..models.ts_api import SiteType, TableauCredentialsType, UserType
from ._base import BaseClient


class TableauAuthenticationClient(BaseClient):
    """Signing in and out. The sign-in methods return the session that all other calls take."""

    namespace = "authentication"
    _may_be_blank = frozenset({"new_site_content_url"})

    @ApiVersionAttribute(1, 0)
    def sign_in(
        self,
        user_name: str,
        password: str,
        site_content_url: str = "",
        user_id_to_impersonate: str | None = None,
    ) -> TableauSession:
        """Sign in with user name and password.

        Args:
            user_name: The user name.
            password: The password.
            site_content_url: The site's name in its URL; empty for the Default site.
            user_id_to_impersonate: LUID of the user to act as. Server administrators only.
        """
        credentials = TableauCredentialsType(name=user_name, password=password)
        return self._sign_in(credentials, user_name, site_content_url, user_id_to_impersonate)

    @ApiVersionAttribute(3, 7)
    def sign_in_with_pat(
        self,
        token_name: str,
        token: str,
        site_content_url: str = "",
        user_id_to_impersonate: str | None = None,
    ) -> TableauSession:
        """Sign in with a personal access token, the recommended way for scripts and for Tableau Cloud.

        Signing in twice with the same token ends its first session.

        Args:
            token_name: The name of the token.
            token: The token's secret.
            site_content_url: The site's name in its URL. Required on Tableau Cloud.
            user_id_to_impersonate: LUID of the user to act as. Server administrators only.
        """
        credentials = TableauCredentialsType(personal_access_token_name=token_name, personal_access_token_secret=token)
        return self._sign_in(credentials, token_name, site_content_url, user_id_to_impersonate)

    @ApiVersionAttribute(3, 16)
    def sign_in_with_jwt(
        self, jwt: str, site_content_url: str = "", is_unified_access_token: bool = False
    ) -> TableauSession:
        """Sign in with a JSON web token issued for a connected app.

        Args:
            jwt: The encoded and signed token.
            site_content_url: The site's name in its URL. Required on Tableau Cloud.
            is_unified_access_token: Whether the token is a unified access token (Tableau Cloud, API 3.27).
        """
        credentials = TableauCredentialsType(jwt=jwt, is_uat=True if is_unified_access_token else None)
        return self._sign_in(credentials, None, site_content_url, None)

    @ApiVersionAttribute(1, 0)
    def sign_out(self, session: TableauSession) -> None:
        """Sign out; the session's token stops working."""
        self._send("POST", session, "auth", "signout", site=False)

    @ApiVersionAttribute(2, 6)
    @OnPremiseOnlyAttribute()
    def switch_site(self, session: TableauSession, new_site_content_url: str) -> TableauSession:
        """Move to another site without signing in again.

        Args:
            session: The current session. It stops working.
            new_site_content_url: The other site's name in its URL; empty for the Default site.
        """
        credentials = self._one(
            TableauCredentialsType,
            "POST",
            session,
            "auth",
            "switchSite",
            site=False,
            body=SiteType(content_url=new_site_content_url),
        )
        return self._new_session(credentials, session.user_name)

    def _sign_in(
        self, credentials: TableauCredentialsType, name: str | None, site_content_url: str, impersonate: str | None
    ) -> TableauSession:
        credentials.site = SiteType(content_url=site_content_url)
        if impersonate:
            credentials.user = UserType(id=impersonate)
        answer = self._one(TableauCredentialsType, "POST", None, "auth", "signin", site=False, body=credentials)
        return self._new_session(answer, name)

    def _new_session(self, credentials: TableauCredentialsType, user_name: str | None) -> TableauSession:
        # The answer does not contain the user's name.
        session = TableauSession(credentials, user_name=user_name)
        session._sign_out = self.sign_out
        return session
