---
name: cognito-authentication
description: Change an issuer or session policy in NexVox.
---

# cognito-authentication

- **Use:** Change an issuer or session policy.
- **Inputs:** issuer, application, trusted scopes and revoke SLO.
- **Steps:** Validate access JWT with bounded JWKS, bind tenant and local session generation.
- **Checks:** Check wrong issuer/kid/client/token_use and revocation without external call each message.
- **Output:** Identity matrix and fail-closed state diagram.
- **Tests:** unit negative and fake clock; live IdP only approved.
- **Risk / prohibited:** Don't treat signature or IdP token as unrevoked session.
- **Reference:** https://docs.aws.amazon.com/cognito/latest/developerguide/amazon-cognito-user-pools-using-tokens-verifying-a-jwt.html
