"""USER_AUTH (choice-based sign-in) through the Cognito user pools API.

Expected answers were captured from AWS (us-east-1, 2026-12-28 and 2026-12-29).
"""

import pytest
from botocore.exceptions import ClientError
from test_cognito import _idp_in_process, _password_client_with_users, _srp_a, _srp_responses, _totp_code

PASSWORD = "Correct1!"


def _error(call, **kwargs):
    with pytest.raises(ClientError) as exc:
        call(**kwargs)
    error = exc.value.response["Error"]
    return error["Code"], error["Message"]


class _Pool:
    def __init__(self, cognito_idp, users=("alice",), **pool_options):
        self.idp = cognito_idp
        self.id = cognito_idp.create_user_pool(PoolName="user-auth", **pool_options)["UserPool"]["Id"]
        self.client = self.add_client()
        for name in users:
            self.add_user(name)

    def add_client(self, flows=("ALLOW_USER_AUTH", "ALLOW_USER_PASSWORD_AUTH", "ALLOW_REFRESH_TOKEN_AUTH"), **options):
        return self.idp.create_user_pool_client(
            UserPoolId=self.id, ClientName="app", ExplicitAuthFlows=list(flows), **options)["UserPoolClient"]["ClientId"]

    def add_user(self, name, permanent=True):
        self.idp.admin_create_user(UserPoolId=self.id, Username=name, MessageAction="SUPPRESS", TemporaryPassword=PASSWORD)
        if permanent:
            self.idp.admin_set_user_password(UserPoolId=self.id, Username=name, Password=PASSWORD, Permanent=True)

    def start(self, username="alice", client=None, **params):
        return {"ClientId": client or self.client, "AuthFlow": "USER_AUTH",
                "AuthParameters": {"USERNAME": username, **params}}

    def initiate(self, *args, **params):
        return self.idp.initiate_auth(**self.start(*args, **params))

    def answer(self, session, username="alice", client=None, challenge="SELECT_CHALLENGE", **responses):
        return {"ClientId": client or self.client, "ChallengeName": challenge, "Session": session,
                "ChallengeResponses": {"USERNAME": username, **responses}}

    def respond(self, session, **kwargs):
        return self.idp.respond_to_auth_challenge(**self.answer(session, **kwargs))


@pytest.fixture
def pool(cognito_idp):
    made = []

    def make(**kwargs):
        made.append(_Pool(cognito_idp, **kwargs))
        return made[-1]

    yield make
    for p in made:
        cognito_idp.delete_user_pool(UserPoolId=p.id)


def test_user_auth_select_password(pool):
    p = pool()
    started = p.initiate()
    assert started["ChallengeName"] == "SELECT_CHALLENGE"
    assert started["ChallengeParameters"] == {}
    assert started["AvailableChallenges"] == ["PASSWORD_SRP", "PASSWORD"]
    assert "AccessToken" in p.respond(started["Session"], ANSWER="PASSWORD", PASSWORD=PASSWORD)["AuthenticationResult"]


def test_user_auth_admin_calls(pool):
    p = pool()
    started = p.idp.admin_initiate_auth(UserPoolId=p.id, **p.start())
    assert started["AvailableChallenges"] == ["PASSWORD_SRP", "PASSWORD"]
    done = p.idp.admin_respond_to_auth_challenge(
        UserPoolId=p.id, **p.answer(started["Session"], ANSWER="PASSWORD", PASSWORD=PASSWORD))
    assert "AccessToken" in done["AuthenticationResult"]


def test_user_auth_preferred_password(pool):
    p = pool()
    assert "AccessToken" in p.initiate(PREFERRED_CHALLENGE="PASSWORD", PASSWORD=PASSWORD)["AuthenticationResult"]
    assert _error(p.initiate, PREFERRED_CHALLENGE="PASSWORD") == (
        "InvalidParameterException", "Missing required parameter PASSWORD")
    assert _error(p.initiate, PREFERRED_CHALLENGE="PASSWORD", PASSWORD="Wrong1!x") == (
        "NotAuthorizedException", "Incorrect username or password.")
    assert _error(p.initiate, PREFERRED_CHALLENGE="NOPE") == (
        "InvalidParameterException", "The preferred challenge must be one of the supported challenges. "
        "[PASSWORD, PASSWORD_SRP, SMS_OTP, EMAIL_OTP, WEB_AUTHN]")
    # A supported challenge the user cannot take falls back to the choice.
    assert p.initiate(PREFERRED_CHALLENGE="EMAIL_OTP")["ChallengeName"] == "SELECT_CHALLENGE"


@pytest.mark.parametrize("preferred,with_session", [(True, True), (True, False), (False, True)])
def test_user_auth_password_srp(pool, preferred, with_session):
    p = pool()
    a, big_a = _srp_a()
    srp_a = format(big_a, "x")
    if preferred:
        started = p.initiate(PREFERRED_CHALLENGE="PASSWORD_SRP", SRP_A=srp_a)
    else:
        started = p.respond(p.initiate()["Session"], ANSWER="PASSWORD_SRP", SRP_A=srp_a)
    assert started["ChallengeName"] == "PASSWORD_VERIFIER"
    request = {"ClientId": p.client, "ChallengeName": "PASSWORD_VERIFIER",
               "ChallengeResponses": _srp_responses(p.id, started["ChallengeParameters"], PASSWORD, a, big_a)}
    if with_session:
        request["Session"] = started["Session"]
    assert "AccessToken" in p.idp.respond_to_auth_challenge(**request)["AuthenticationResult"]


def test_user_auth_srp_a_is_validated(pool):
    p = pool()
    missing = ("InvalidParameterException", "Missing required parameter SRP_A")
    assert _error(p.initiate, PREFERRED_CHALLENGE="PASSWORD_SRP") == missing
    assert _error(p.respond, session=p.initiate()["Session"], ANSWER="PASSWORD_SRP") == missing
    assert "Value 'zz' at 'sRPA'" in _error(p.initiate, PREFERRED_CHALLENGE="PASSWORD_SRP", SRP_A="zz")[1]


def test_user_auth_session_is_spent_by_an_accepted_choice(pool):
    p = pool()
    session = p.initiate()["Session"]
    unavailable = ("InvalidParameterException", "The selected challenge is not available.")
    spent = ("NotAuthorizedException", "Invalid session for the user, session can only be used once.")
    assert _error(p.respond, session=session) == ("InvalidParameterException", "Missing required parameter ANSWER")
    assert _error(p.respond, session=session, ANSWER="SMS_OTP") == unavailable
    assert _error(p.respond, session=session, ANSWER="PASSWORD", PASSWORD="Wrong1!x") == (
        "NotAuthorizedException", "Incorrect username or password.")
    assert _error(p.respond, session=session, ANSWER="PASSWORD", PASSWORD=PASSWORD) == spent


def test_user_auth_session_expires(monkeypatch):
    mod, call = _idp_in_process(monkeypatch, auth=False)
    pid, _, _ = _password_client_with_users(call, "alice")
    cid = call("CreateUserPoolClient", UserPoolId=pid, ClientName="choice",
               ExplicitAuthFlows=["ALLOW_USER_AUTH"])["UserPoolClient"]["ClientId"]
    session = call("InitiateAuth", ClientId=cid, AuthFlow="USER_AUTH", AuthParameters={"USERNAME": "alice"})["Session"]
    mod._challenge_sessions[session]["expires_at"] = 0
    assert call("RespondToAuthChallenge", ClientId=cid, ChallengeName="SELECT_CHALLENGE", Session=session,
                ChallengeResponses={"USERNAME": "alice", "ANSWER": "PASSWORD", "PASSWORD": "Passw0rd!"}) == (
        "NotAuthorizedException", "Invalid session for the user, session is expired.")


def test_user_auth_session_belongs_to_one_user_and_client(pool):
    p = pool(users=("alice", "bob"))
    mismatch = ("CodeMismatchException", "Invalid code or auth state for the user.")
    session = p.initiate()["Session"]
    choice = {"ANSWER": "PASSWORD", "PASSWORD": PASSWORD}
    assert _error(p.respond, session=session, username="bob", **choice) == mismatch
    assert _error(p.respond, session=session, client=p.add_client(), **choice) == mismatch
    assert _error(p.respond, session="x" * 40, **choice) == ("CodeMismatchException", "Invalid code/session provided")
    request = p.answer(session, **choice)
    del request["Session"]
    assert _error(p.idp.respond_to_auth_challenge, **request) == (
        "InvalidParameterException", "Missing required parameter Session")
    # It cannot be redeemed as a custom challenge either (eu-north-1 capture).
    assert _error(p.respond, session=session, challenge="CUSTOM_CHALLENGE", ANSWER="x") == (
        "NotAuthorizedException", "Invalid session for the user.")


def test_user_auth_accepts_an_alias_and_the_username_it_resolves_to(pool):
    p = pool(users=(), UsernameAttributes=["email"])
    p.add_user("kim@example.com")
    username = p.idp.admin_get_user(UserPoolId=p.id, Username="kim@example.com")["Username"]
    for name in ("kim@example.com", username):
        session = p.initiate("kim@example.com")["Session"]
        assert "AuthenticationResult" in p.respond(session, username=name, ANSWER="PASSWORD", PASSWORD=PASSWORD)


def test_user_auth_request_errors(pool):
    p = pool(users=("alice", "off"))
    refused = ("InvalidParameterException", "USER_AUTH flow not enabled for this client")
    assert _error(p.initiate, client=p.add_client(["ALLOW_USER_PASSWORD_AUTH"])) == refused
    assert _error(p.initiate, client=p.add_client([])) == refused
    assert _error(p.idp.admin_initiate_auth, UserPoolId=p.id, **p.start(client=p.add_client([]))) == refused
    assert _error(p.idp.initiate_auth, ClientId=p.client, AuthFlow="USER_AUTH", AuthParameters={}) == (
        "InvalidParameterException", "Missing required parameter auth parameters.")
    assert _error(p.idp.initiate_auth, ClientId=p.client, AuthFlow="USER_AUTH",
                  AuthParameters={"PREFERRED_CHALLENGE": "PASSWORD"}) == (
        "InvalidParameterException", "Missing required parameter USERNAME")
    assert _error(p.initiate, username="ghost") == ("UserNotFoundException", "User does not exist.")
    session = p.initiate("off")["Session"]
    p.idp.admin_disable_user(UserPoolId=p.id, Username="off")
    disabled = ("NotAuthorizedException", "User is disabled.")
    assert _error(p.initiate, username="off") == disabled
    assert _error(p.respond, session=session, username="off", ANSWER="PASSWORD", PASSWORD=PASSWORD) == disabled
    p.idp.sign_up(ClientId=p.client, Username="new", Password=PASSWORD)
    unconfirmed = ("UserNotConfirmedException", "User is not confirmed.")
    assert _error(p.initiate, username="new") == unconfirmed
    # A client that hides users offers the choice, and refuses only the password (eu-north-1 capture).
    hiding = p.add_client(PreventUserExistenceErrors="ENABLED")
    assert p.initiate("new", client=hiding)["AvailableChallenges"] == ["PASSWORD_SRP", "PASSWORD"]
    assert _error(p.initiate, username="new", client=hiding, PREFERRED_CHALLENGE="PASSWORD",
                  PASSWORD=PASSWORD) == unconfirmed


def test_user_auth_hides_unknown_users(pool):
    p = pool()
    hiding = p.add_client(PreventUserExistenceErrors="ENABLED")
    known, unknown = p.initiate(client=hiding), p.initiate("ghost", client=hiding)
    assert unknown["ChallengeName"] == known["ChallengeName"]
    assert unknown["AvailableChallenges"] == known["AvailableChallenges"]
    wrong = ("NotAuthorizedException", "Incorrect username or password.")
    assert _error(p.respond, session=unknown["Session"], username="ghost", client=hiding,
                  ANSWER="PASSWORD", PASSWORD=PASSWORD) == wrong
    assert _error(p.initiate, username="ghost", client=hiding, PREFERRED_CHALLENGE="PASSWORD", PASSWORD=PASSWORD) == wrong
    a, big_a = _srp_a()
    srp = p.initiate("ghost", client=hiding, PREFERRED_CHALLENGE="PASSWORD_SRP", SRP_A=format(big_a, "x"))
    responses = _srp_responses(p.id, srp["ChallengeParameters"], PASSWORD, a, big_a)
    assert _error(p.idp.respond_to_auth_challenge, ClientId=hiding, ChallengeName="PASSWORD_VERIFIER",
                  ChallengeResponses=responses) == wrong


def _srp_answer(p, client, started, a, big_a, password=PASSWORD):
    return {"ClientId": client, "ChallengeName": "PASSWORD_VERIFIER",
            "ChallengeResponses": _srp_responses(p.id, started["ChallengeParameters"], password, a, big_a)}


def test_user_auth_hiding_client_and_a_disabled_user(pool):
    """AWS offers a disabled user the choice, then says it is disabled."""
    p = pool(users=("off@example.com",), UsernameAttributes=["email"])
    hiding = p.add_client(["ALLOW_USER_AUTH", "ALLOW_USER_SRP_AUTH"], PreventUserExistenceErrors="ENABLED")
    name, disabled = "off@example.com", ("NotAuthorizedException", "User is disabled.")
    before = p.initiate(name, client=hiding)["Session"]
    p.idp.admin_disable_user(UserPoolId=p.id, Username=name)
    started = p.initiate(name, client=hiding)
    assert started["AvailableChallenges"] == ["PASSWORD_SRP", "PASSWORD"]
    for session in (started["Session"], before):
        assert _error(p.respond, session=session, username=name, client=hiding, ANSWER="PASSWORD",
                      PASSWORD=PASSWORD) == disabled
    assert _error(p.initiate, username=name, client=hiding, PREFERRED_CHALLENGE="PASSWORD", PASSWORD=PASSWORD) == disabled

    a, big_a = _srp_a()
    srp_a = format(big_a, "x")
    session = p.initiate(name, client=hiding)["Session"]
    for challenge in (p.initiate(name, client=hiding, PREFERRED_CHALLENGE="PASSWORD_SRP", SRP_A=srp_a),
                      p.respond(session, username=name, client=hiding, ANSWER="PASSWORD_SRP", SRP_A=srp_a),
                      p.idp.initiate_auth(ClientId=hiding, AuthFlow="USER_SRP_AUTH",
                                          AuthParameters={"USERNAME": name, "SRP_A": srp_a})):
        assert _error(p.idp.respond_to_auth_challenge, **_srp_answer(p, hiding, challenge, a, big_a, "Wrong1!x")) == (
            "NotAuthorizedException", "Incorrect username or password.")
        assert _error(p.idp.respond_to_auth_challenge, **_srp_answer(p, hiding, challenge, a, big_a)) == disabled


def test_srp_sign_in_of_a_user_disabled_meanwhile(pool):
    p = pool()
    a, big_a = _srp_a()
    started = p.initiate(PREFERRED_CHALLENGE="PASSWORD_SRP", SRP_A=format(big_a, "x"))
    p.idp.admin_disable_user(UserPoolId=p.id, Username="alice")
    assert _error(p.idp.respond_to_auth_challenge, **_srp_answer(p, p.client, started, a, big_a)) == (
        "NotAuthorizedException", "User is disabled.")


def test_user_auth_answered_for_an_unknown_or_deleted_user(pool):
    p = pool(users=("alice", "gone"))
    hiding = p.add_client(PreventUserExistenceErrors="ENABLED")
    sessions = {(client, name): p.initiate(name, client=client)["Session"]
                for client in (p.client, hiding) for name in ("alice", "gone")}
    p.idp.admin_delete_user(UserPoolId=p.id, Username="gone")
    for (client, name), session in sessions.items():
        assert _error(p.respond, session=session, client=client, username="gone" if name == "gone" else "ghost",
                      ANSWER="PASSWORD", PASSWORD=PASSWORD) == (
            "CodeMismatchException", "Invalid code or auth state for the user.")


def test_user_auth_does_not_take_the_sub(pool):
    p = pool()
    sub = next(a["Value"] for a in p.idp.admin_get_user(UserPoolId=p.id, Username="alice")["UserAttributes"]
               if a["Name"] == "sub")
    unknown = ("UserNotFoundException", "User does not exist.")
    assert _error(p.initiate, username=sub) == unknown
    answer = {"username": sub, "ANSWER": "PASSWORD", "PASSWORD": PASSWORD}
    assert _error(p.respond, session=p.initiate()["Session"], **answer) == unknown
    hiding = p.add_client(PreventUserExistenceErrors="ENABLED")
    assert _error(p.respond, session=p.initiate(client=hiding)["Session"], client=hiding, **answer) == (
        "NotAuthorizedException", "Incorrect username or password.")


def test_user_without_a_password_cannot_sign_in_with_one(monkeypatch):
    mod, call = _idp_in_process(monkeypatch, auth=False)
    pid, _, _ = _password_client_with_users(call, "fed")
    cid = call("CreateUserPoolClient", UserPoolId=pid, ClientName="all", ExplicitAuthFlows=[
        "ALLOW_USER_AUTH", "ALLOW_USER_PASSWORD_AUTH", "ALLOW_USER_SRP_AUTH", "ALLOW_ADMIN_USER_PASSWORD_AUTH",
    ])["UserPoolClient"]["ClientId"]
    # As a federated sign-in stores it.
    mod._user_pools[pid]["_users"]["fed"]["_password"] = ""
    password, srp = {"PASSWORD": "Anything1!"}, {"SRP_A": format(_srp_a()[1], "x")}
    refused = ("InvalidParameterException", "Invalid input given")
    for flow, params in (("USER_PASSWORD_AUTH", password), ("USER_SRP_AUTH", srp)):
        assert call("InitiateAuth", ClientId=cid, AuthFlow=flow, AuthParameters={"USERNAME": "fed", **params}) == refused
    assert call("AdminInitiateAuth", UserPoolId=pid, ClientId=cid, AuthFlow="ADMIN_USER_PASSWORD_AUTH",
                AuthParameters={"USERNAME": "fed", **password}) == refused
    for params in (password, {"PREFERRED_CHALLENGE": "PASSWORD", **password}, {"PREFERRED_CHALLENGE": "PASSWORD_SRP", **srp}):
        assert call("InitiateAuth", ClientId=cid, AuthFlow="USER_AUTH", AuthParameters={"USERNAME": "fed", **params}) == refused


def test_user_auth_temporary_password_asks_for_a_new_one(pool):
    p = pool(users=())
    p.add_user("temp", permanent=False)
    done = p.respond(p.initiate("temp")["Session"], username="temp", ANSWER="PASSWORD", PASSWORD=PASSWORD)
    assert done["ChallengeName"] == "NEW_PASSWORD_REQUIRED"


def test_user_auth_password_goes_on_to_mfa(pool):
    p = pool()
    p.idp.set_user_pool_mfa_config(UserPoolId=p.id, MfaConfiguration="OPTIONAL",
                                   SoftwareTokenMfaConfiguration={"Enabled": True})
    assert p.initiate()["AvailableChallenges"] == ["PASSWORD_SRP", "PASSWORD"]
    access = p.initiate(PREFERRED_CHALLENGE="PASSWORD", PASSWORD=PASSWORD)["AuthenticationResult"]["AccessToken"]
    secret = p.idp.associate_software_token(AccessToken=access)["SecretCode"]
    p.idp.verify_software_token(AccessToken=access, UserCode=_totp_code(secret))
    p.idp.set_user_mfa_preference(AccessToken=access, SoftwareTokenMfaSettings={"Enabled": True, "PreferredMfa": True})
    started = p.initiate()
    assert started["AvailableChallenges"] == ["PASSWORD_SRP", "PASSWORD"]
    challenge = p.respond(started["Session"], ANSWER="PASSWORD", PASSWORD=PASSWORD)
    assert challenge["ChallengeName"] == "SOFTWARE_TOKEN_MFA"
    done = p.respond(challenge["Session"], challenge="SOFTWARE_TOKEN_MFA", SOFTWARE_TOKEN_MFA_CODE=_totp_code(secret))
    assert "AccessToken" in done["AuthenticationResult"]


@pytest.mark.auth_contract
def test_user_auth_public_calls_need_no_credentials(cognito_idp):
    # botocore sends both calls unsigned.
    p = _Pool(cognito_idp)
    try:
        started = cognito_idp.initiate_auth(**p.start())
        done = cognito_idp.respond_to_auth_challenge(
            **p.answer(started["Session"], ANSWER="PASSWORD", PASSWORD=PASSWORD))
        assert "AccessToken" in done["AuthenticationResult"]
    finally:
        cognito_idp.delete_user_pool(UserPoolId=p.id)


def test_user_auth_email_otp_pool(pool):
    """A pool with EMAIL_OTP offers it, starts it alone when it is the only factor (eu-north-1 capture)."""
    p = pool(users=(), Policies={"SignInPolicy": {"AllowedFirstAuthFactors": ["PASSWORD", "EMAIL_OTP"]}})
    email = [{"Name": "email", "Value": "ann@example.com"}, {"Name": "email_verified", "Value": "true"}]
    p.idp.admin_create_user(UserPoolId=p.id, Username="ann", MessageAction="SUPPRESS", TemporaryPassword=PASSWORD,
                            UserAttributes=email)
    p.idp.admin_set_user_password(UserPoolId=p.id, Username="ann", Password=PASSWORD, Permanent=True)
    started = p.initiate("ann")
    assert started["AvailableChallenges"] == ["PASSWORD_SRP", "PASSWORD", "EMAIL_OTP"]
    otp = p.respond(started["Session"], username="ann", ANSWER="EMAIL_OTP")
    assert otp["ChallengeName"] == "EMAIL_OTP"
    assert otp["ChallengeParameters"] == {"CODE_DELIVERY_DELIVERY_MEDIUM": "EMAIL", "CODE_DELIVERY_DESTINATION": "a***@e***"}
    assert _error(p.respond, session=otp["Session"], username="ann", challenge="EMAIL_OTP", EMAIL_OTP_CODE="000000") == (
        "CodeMismatchException", "Invalid code or auth state for the user.")
    done = p.respond(otp["Session"], username="ann", challenge="EMAIL_OTP", EMAIL_OTP_CODE="123456")
    assert "AccessToken" in done["AuthenticationResult"]
    assert _error(p.respond, session=otp["Session"], username="ann", challenge="EMAIL_OTP", EMAIL_OTP_CODE="123456") == (
        "NotAuthorizedException", "Invalid session for the user, session can only be used once.")
    hiding = p.add_client(PreventUserExistenceErrors="ENABLED")
    ghost = p.initiate("ghost", client=hiding)
    assert (ghost["ChallengeName"], ghost["AvailableChallenges"]) == ("EMAIL_OTP", ["EMAIL_OTP"])
    assert ghost["ChallengeParameters"]["CODE_DELIVERY_DESTINATION"].startswith("g***@")
    assert _error(p.respond, session=ghost["Session"], username="ghost", client=hiding, challenge="EMAIL_OTP",
                  EMAIL_OTP_CODE="123456") == ("CodeMismatchException", "Invalid code or auth state for the user.")
