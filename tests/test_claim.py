import pytest
from data.INGESTION.icd_codes import get_access_token


headers = {
    'Authorization': f'Bearer'
}


def test_icd(mocker):
    mock_post = mocker.patch('data.INGESTION.icd_codes.requests.post')

    mock_post.return_value.status_code = 200
    mock_post.return_value.json.return_value = {'access_token': 'eyJhbGciOiJSslN', 'expires_in': 3600, 'token_type': 'Bearer'}

    resp = get_access_token()

    assert resp == {'access_token': 'eyJhbGciOiJSslN', 'expires_in': 3600, 'token_type': 'Bearer'}
    mock_post.assert_called_once_with('https://icdaccessmanagement.who.int/connect/token',data = {'client_id': '09bf0f21-9dc3-41e0-966e-8ae3d476cc42_17a6ae0c-9a45-422d-a28b-796746818192', 'client_secret': 'LygaivVEeV6GFKSgXOePgC7fB2eAf0aIxR2pqgtsPAQ=', 'scope': 'icdapi_access', 'grant_type': 'client_credentials'}, verify=False)