//! PA-711: signature compatibility across the rsa 0.9 -> 0.10 and
//! jsonwebtoken 11 -> 12 upgrade.
//!
//! The vectors below were produced with the pre-upgrade code (rsa 0.9.10,
//! jsonwebtoken 11) on 2026-11-27. PKCS#1 v1.5 signing is deterministic, so the
//! upgraded code must reproduce the exact same signature bytes that SNAP
//! partners already verify, and must keep verifying tokens signed before it.
//!
//! TEST-ONLY KEY: a synthetic 2048-bit key generated for this file, never used
//! by any service, partner or environment.

const TEST_ONLY_PRIVATE_KEY_PEM: &str = r"-----BEGIN RSA PRIVATE KEY-----
MIIEowIBAAKCAQEArEl3xt5KaIauGH9FoLgKh7PXrdyeSOkYgau2lfPyW0+ZEGQR
wnwOfs2q7D2Hnfe/BcLJDhCHK0IoGN5L8NMBhk7pki8/iPnyoUlA8lQ2fFZRShV9
4LoFR79dP+wxoI/E7FzM4pIi8PPpb9/5JW1Qmpj/qDgXWXbCrWDQaDUvZ7P1cKfO
/rQH1NK0cXwQZGe/Xobozp+mmIMIshZQw0qhJBh1HaO7Uot9bFiR/6ruquTxuWvQ
/GXHfpLsBRv/fNS+n60HW4l94T5SVkyHGL7kzn2BuZn0XPkhZni8nxf+Y0FmyaYf
KyhnLH1rdCiNAagPuQBR4pDHrnt6cvUd75BuVwIDAQABAoIBABpgEO8n/rorzCFB
8rXdFveZZ65dNPoyfSb007n3I6Yo9GTW/QUKGun8sGsELGvZjqviGweFLjxIH31X
IscWdohKMmXHx/E/Wo6oeUHf9ItqZ31w9tldgQtv12W+0gYjnGEW/+K7vo+mt5kB
79Fz/7/7JkBpfeGbVchXJvCdG8nDOZ6/YuvCQKWNEbwYnmWd5ewAbUxaVxXBFa+8
tn2lo8r4HX50cmiOEQ5L3NuucVcrCA30mcEExkL8Zt7An+sa9iY83V67tFxZfoQy
4VP5l3+38ZxH5K7i0yF2KYaqBn6ZmjO2EgAtT4+zLwTZTp0Amw2nNhf5yE3fwRNF
ZnqTbbkCgYEA4O1lCZ43nMQeHJOsE1xCv88gCASxN0Z3C9gg/7OW5jEEbiYIvLQ8
QBFYVHrIlBOMqKYItHHoqhGnzG2IVl4ltaIAaHuVxZ/TH7/tLCZvc624gGsGme57
B1SZri7o+HIlylfnnCFZUrR6C6IlS3o7mKXbzGZ/M7hoBae9jgyZjIMCgYEAxBZv
j0eaisLJld87eVAxkFbgHxqfHt3lA4qEdFcrIgsXSAsgZQnsTKFTFg7KFnlUK/Zo
9kboz1ptlt/gPe9UWHEoj5NaCSOlP90Khv2QmN+q3lg1LOQ8Kyh4iMPwH2qI+hRM
YxYS9Wpx/hGJ6qPKqwSxp+AK780lrQElMnLGFp0CgYEAoXDi519fbS66qio4BQFg
i4mf5QFxLUpvYdnz/XQqZ/hgxKqZ9M+suxN4AdLLKrVJbTcW4mUr6P2ZIbqwc8VJ
ba/keRnTKzCG+a/pDJpdvnq/BbVL3Kp2NZG8aHAVGVXc1/n2LHMnSJxvSPBNsnn+
UpchRvl+bWH7j6uQ+2cBwv8CgYAtrdhRNWn/9z6EplsxeIgDSums9UOqKiDmgUc3
3vKSXKkQxF7IitY8R7yWP929/IeqMh3jeUNUwokTA5Y2d2FbtQiw4a+wv1gIl5KT
PdCIfFpOr5e7nHOTzjq+CX8Pon7EWyQsVQEXoLNrb2SEf6F/03kbVWrW0CB9u+2R
YgFZVQKBgFRxaqxbhS3zoy3xqwCRK5YrZ7lmC5+QJJ56N3IoPQ22nVKGMPGshivK
tyy5/2pBRYyhjPaqYGUyy5lEGviVpeaEe/1+QskPVMKvQcv+h98O4mUXhYE3b3Gv
tCj3rjn+C/Hz+oFfP4l2k4vVVkNzohznMytc/UesF3OP8RZsYwIN
-----END RSA PRIVATE KEY-----
";

const TEST_ONLY_PUBLIC_KEY_PEM: &str = r"-----BEGIN PUBLIC KEY-----
MIIBIjANBgkqhkiG9w0BAQEFAAOCAQ8AMIIBCgKCAQEArEl3xt5KaIauGH9FoLgK
h7PXrdyeSOkYgau2lfPyW0+ZEGQRwnwOfs2q7D2Hnfe/BcLJDhCHK0IoGN5L8NMB
hk7pki8/iPnyoUlA8lQ2fFZRShV94LoFR79dP+wxoI/E7FzM4pIi8PPpb9/5JW1Q
mpj/qDgXWXbCrWDQaDUvZ7P1cKfO/rQH1NK0cXwQZGe/Xobozp+mmIMIshZQw0qh
JBh1HaO7Uot9bFiR/6ruquTxuWvQ/GXHfpLsBRv/fNS+n60HW4l94T5SVkyHGL7k
zn2BuZn0XPkhZni8nxf+Y0FmyaYfKyhnLH1rdCiNAagPuQBR4pDHrnt6cvUd75Bu
VwIDAQAB
-----END PUBLIC KEY-----
";

const CLIENT_KEY: &str = "PA711-CLIENT-KEY";
const TIMESTAMP: &str = "2026-11-27T10:00:00+07:00";

/// rsa_sign(CLIENT_KEY, TIMESTAMP) with rsa 0.9.10.
const GOLDEN_SIGNATURE_B64: &str = "h4eWFiaIGyo6WBslmsZz+sdQuHNutY64BNp5cUMcV850Q+a51Q9q4pqQhKILWAGy0yVysa1PLVM8KSivSz+P96/dekKGjV8Y4z0dBog73n1nOvk/X6a4v1rTn24eGLm6SFytx8RHMdRCIcEvk7LKZKT9zWrowpEul2v4sw9Qu7OrjnGK2rsl3Qm45XyHwv7bC6VTMZmh70k8/a1QxISs9xvljjYpEgw/CzQSbW+ZJnfJftmE7mPIqutcm2v6gEYZhDP/uTCLuEWaOsDu1CQiMqWJERX36r41g/AIM5T56MzIUin4wrkfgI8pUBefLKrncrBDJIDWBzfzG6BS/jL8ew==";

/// RS256 JWT {"sub":"pa711-golden","iss":"pa711-test"} signed with jsonwebtoken 11.
const GOLDEN_JWT: &str = "eyJ0eXAiOiJKV1QiLCJhbGciOiJSUzI1NiJ9.eyJzdWIiOiJwYTcxMS1nb2xkZW4iLCJpc3MiOiJwYTcxMS10ZXN0In0.c3ri8RlmFGe3JPccmDULj_Z4VQHsRAcdcAWVFK53_tJP9taXNTOGmEWr4xIYvMBNrQWca5rGMBrIiAyP2RaVDbFc_h-I6Wf4Xs7vQaCxN8aq7turzOajqzF1dzqpW7sXJAgGzFoTVmCdMl4VSzOEsqF9gsnBH3OuI3GRSrmDv4NPz-lsn6NigYuurrI_642QH2ynXRlN2V2MOtmZuCnTP7iUBqz1VjuVZSjvCc80q7BZh_XArFcGC9Yg51NPLDrQqbz7Kzn7TbnXUel7JJNORVaZWOjgXgDV4PTK8u8Q3APQFuoEWk25n_wYIjpx73TCI3AhGP8KCtYUfwXMHX5-Tg";

#[test]
fn rsa_sign_reproduces_the_pre_upgrade_signature_bytes() {
    let sig = pc_snapbi::rsa_sign(TEST_ONLY_PRIVATE_KEY_PEM, CLIENT_KEY, TIMESTAMP).unwrap();
    assert_eq!(
        sig, GOLDEN_SIGNATURE_B64,
        "signature bytes changed across the rsa upgrade"
    );
}

#[test]
fn rsa_verify_accepts_the_pre_upgrade_signature() {
    assert!(pc_snapbi::rsa_verify(
        TEST_ONLY_PUBLIC_KEY_PEM,
        CLIENT_KEY,
        TIMESTAMP,
        GOLDEN_SIGNATURE_B64
    )
    .unwrap());
}

#[test]
fn rsa_verify_rejects_a_tampered_message_or_signature() {
    assert!(!pc_snapbi::rsa_verify(
        TEST_ONLY_PUBLIC_KEY_PEM,
        CLIENT_KEY,
        "2026-11-27T10:00:01+07:00",
        GOLDEN_SIGNATURE_B64
    )
    .unwrap_or(false));
    assert!(!pc_snapbi::rsa_verify(
        TEST_ONLY_PUBLIC_KEY_PEM,
        "OTHER-CLIENT",
        TIMESTAMP,
        GOLDEN_SIGNATURE_B64
    )
    .unwrap_or(false));
    let mut bad = GOLDEN_SIGNATURE_B64.as_bytes().to_vec();
    bad[10] = if bad[10] == b'A' { b'B' } else { b'A' };
    assert!(!pc_snapbi::rsa_verify(
        TEST_ONLY_PUBLIC_KEY_PEM,
        CLIENT_KEY,
        TIMESTAMP,
        std::str::from_utf8(&bad).unwrap()
    )
    .unwrap_or(false));
}

#[test]
fn verify_jwt_rs256_accepts_a_pre_upgrade_token() {
    let claims = pc_snapbi::verify_jwt_rs256(TEST_ONLY_PUBLIC_KEY_PEM, GOLDEN_JWT).unwrap();
    assert_eq!(
        claims.extra.get("sub").and_then(|v| v.as_str()),
        Some("pa711-golden")
    );
}

#[test]
fn verify_jwt_rs256_rejects_a_tampered_token() {
    let mut parts: Vec<String> = GOLDEN_JWT.split('.').map(str::to_string).collect();
    // Swap the payload for another one: the signature no longer matches.
    parts[1] = "eyJzdWIiOiJhdHRhY2tlciJ9".to_string();
    assert!(pc_snapbi::verify_jwt_rs256(TEST_ONLY_PUBLIC_KEY_PEM, &parts.join(".")).is_err());
}

#[test]
fn errors_never_contain_private_key_material() {
    let err = pc_snapbi::rsa_sign(
        "-----BEGIN RSA PRIVATE KEY-----\nnot-a-key\n-----END RSA PRIVATE KEY-----",
        CLIENT_KEY,
        TIMESTAMP,
    )
    .unwrap_err();
    let msg = format!("{err:#}");
    assert!(!msg.contains("BEGIN"), "error leaks key material: {msg}");
    let key_body: String = TEST_ONLY_PRIVATE_KEY_PEM
        .lines()
        .nth(1)
        .unwrap_or_default()
        .to_string();
    let err = pc_snapbi::rsa_verify("garbage", CLIENT_KEY, TIMESTAMP, GOLDEN_SIGNATURE_B64);
    if let Err(e) = err {
        assert!(!format!("{e:#}").contains(&key_body));
    }
}
