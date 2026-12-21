"""DICOMweb domain API: request parsing, DICOM JSON and HTTP behaviour.

The strategy dispatch is replaced with recorded payloads and fixed records; the
strategy side is covered by tests/integration/test_dicom_dicomweb_mongo.py.
"""
import io
import json

import pytest
from fastapi.testclient import TestClient

from kehrnel.api.app import create_app
from kehrnel.api.domains.dicom import contract, qido, routes

STUDY, SERIES, SOP = "2.25.100", "2.25.200", "2.25.300"
CT = "1.2.840.10008.5.1.4.1.1.2"
BASE = contract.BASE


@pytest.fixture
def calls(monkeypatch):
    seen = []
    records = {
        "studies": [{"studyUid": STUDY, "patientId": "P1", "studyDate": "20240102", "studyDescription": "Chest CT",
                     "modalities": ["CT"], "seriesCount": 1, "instanceCount": 2}],
        "series": [{"studyUid": STUDY, "seriesUid": SERIES, "modality": "CT", "instanceCount": 2}],
        "instances": [{"studyUid": STUDY, "seriesUid": SERIES, "sopUid": SOP, "sopClassUid": CT, "instanceNumber": 1,
                       "header": {"00180050": {"vr": "DS", "Value": ["1.25"]}, "00080018": {"vr": "UI", "Value": [SOP]}}}],
    }

    async def dispatch(request, op, payload):
        seen.append((op, payload))
        if op == "dicomweb_search":
            return {"records": records[payload["level"]], "more": payload["level"] == "studies"}
        if op == "dicomweb_metadata":
            return {"headers": [records["instances"][0]["header"]]}
        if op == "dicomweb_binaries":
            return {"objects": [{"sopUid": SOP, "content": _dicom_file()}]}
        raise AssertionError(op)

    monkeypatch.setattr(routes, "_dispatch", dispatch)
    return seen


@pytest.fixture
def client(tmp_path):
    return TestClient(create_app(str(tmp_path / "registry.json")))


def _dicom_file() -> bytes:
    pydicom = pytest.importorskip("pydicom")
    from pydicom.dataset import FileDataset, FileMetaDataset
    from pydicom.uid import ExplicitVRLittleEndian
    meta = FileMetaDataset()
    meta.MediaStorageSOPClassUID, meta.MediaStorageSOPInstanceUID = CT, SOP
    meta.TransferSyntaxUID = ExplicitVRLittleEndian
    ds = FileDataset("x.dcm", {}, file_meta=meta, preamble=b"\0" * 128)
    ds.SOPClassUID, ds.SOPInstanceUID = CT, SOP
    ds.Rows, ds.Columns, ds.SamplesPerPixel, ds.BitsAllocated, ds.BitsStored, ds.HighBit = 2, 2, 1, 8, 8, 7
    ds.PixelRepresentation, ds.PhotometricInterpretation, ds.NumberOfFrames = 0, "MONOCHROME2", 2
    ds.PixelData = bytes(range(8))
    buffer = io.BytesIO()
    ds.save_as(buffer, enforce_file_format=True)
    return buffer.getvalue()


def test_parse_builds_strategy_criteria_from_keywords_tags_and_path():
    parsed = qido.parse("instances", {"00080060": ["CT"], "StudyDate": ["20240101-20240131"],
                                      "InstanceNumber": ["3"], "limit": ["10"]},
                        {"study": STUDY, "series": SERIES})
    assert parsed["payload"] == {"level": "instances", "limit": 10, "offset": 0, "criteria": {
        "studyUid": STUDY, "seriesUid": SERIES, "modality": "CT", "instanceNumber": 3,
        "dateFrom": "2024-01-01", "dateTo": "2024-01-31"}}


@pytest.mark.parametrize("query,message", [
    ({"SOPInstanceUID": [SOP]}, "Unsupported"),
    ({"StudyDate": ["2024"]}, "StudyDate"),
    ({"StudyDate": ["20240201-20240101"]}, "after"),
    ({"limit": ["1000"]}, "limit"),
    ({"StudyInstanceUID": ["abc"]}, "UID"),
    ({"includefield": ["all,PatientID"]}, "cannot be combined"),
    ({"StudyInstanceUID": ["2.25.1\\abc"]}, "UID"),
    ({"StudyInstanceUID": ["\\".join(f"2.25.{n}" for n in range(101))]}, "at most 100"),
])
def test_parse_rejects_invalid_requests(query, message):
    with pytest.raises(qido.DicomWebError, match=message):
        qido.parse("studies", query, {})


def test_open_date_range_and_includefield_resolution():
    parsed = qido.parse("instances", {"StudyDate": ["-20240131"], "includefield": ["SliceThickness,00280010"]}, {})
    assert parsed["payload"]["criteria"] == {"dateTo": "2024-01-31"}
    assert parsed["includeTags"] == ["00180050", "00280010"]
    assert parsed["payload"]["includeHeaders"] is True


def test_qido_studies_returns_dicom_json_and_pagination_warning(client, calls):
    response = client.get(BASE + "/studies", params={"PatientID": "P1", "ModalitiesInStudy": "CT"},
                          headers={"x-active-env": "env"})
    assert response.status_code == 200, response.text
    assert response.headers["content-type"].startswith("application/dicom+json")
    assert "Warning" in response.headers
    study = response.json()[0]
    assert study["0020000D"] == {"vr": "UI", "Value": [STUDY]}
    assert study["00080061"] == {"vr": "CS", "Value": ["CT"]}
    assert study["00201208"] == {"vr": "IS", "Value": [2]}
    assert calls[0] == ("dicomweb_search", {"level": "studies", "limit": 25, "offset": 0,
                                            "criteria": {"patientId": "P1", "modality": "CT"}})


def test_qido_instances_with_includefield_merges_header_values(client, calls):
    response = client.get(f"{BASE}/studies/{STUDY}/series/{SERIES}/instances", params={"includefield": "SliceThickness"})
    assert response.status_code == 200, response.text
    assert response.json()[0]["00180050"] == {"vr": "DS", "Value": ["1.25"]}
    assert calls[0][1]["includeHeaders"] is True


def test_wado_metadata_and_negotiation(client, calls):
    ok = client.get(f"{BASE}/studies/{STUDY}/series/{SERIES}/instances/{SOP}/metadata")
    assert ok.status_code == 200 and ok.json()[0]["00080018"]["Value"] == [SOP]
    assert calls[-1] == ("dicomweb_metadata", {"studyUid": STUDY, "seriesUid": SERIES, "sopUid": SOP, "limit": 100})
    refused = client.get(f"{BASE}/studies/{STUDY}/metadata", headers={"accept": "application/xml"})
    assert refused.status_code == 406


def test_wado_object_and_frames_are_multipart(client, calls):
    # Skip at the test boundary when the optional DICOM extra is absent.
    # Raising pytest's skip inside an ASGI task instead becomes an exception group.
    pytest.importorskip("pydicom")
    obj = client.get(f"{BASE}/studies/{STUDY}/series/{SERIES}/instances/{SOP}")
    assert obj.status_code == 200, obj.text
    assert 'type="application/dicom"' in obj.headers["content-type"]
    frames = client.get(f"{BASE}/studies/{STUDY}/series/{SERIES}/instances/{SOP}/frames/2",
                        headers={"accept": 'multipart/related; type="application/octet-stream"'})
    assert frames.status_code == 200, frames.text
    assert b"\r\n\r\n" + bytes([4, 5, 6, 7]) + b"\r\n" in frames.content
    missing = client.get(f"{BASE}/studies/{STUDY}/series/{SERIES}/instances/{SOP}/frames/3")
    assert missing.status_code == 400


def test_stow_is_disabled_and_service_description_is_consistent(client):
    assert client.post(BASE + "/studies", content=b"x").status_code == 405
    capabilities = client.get(BASE + "/capabilities").json()
    spec = client.get("/v1" + BASE + "/openapi.json").json()
    assert capabilities["mode"] == "read-only"
    assert len(capabilities["operations"]) == len(contract.OPERATIONS) == 15
    assert {op["operationId"] for path in spec["paths"].values() for op in path.values()} >= {
        op["id"] for op in contract.OPERATIONS}
    assert json.dumps(spec)  # serializable


def test_env_id_query_parameter_selects_environment_and_is_not_a_qido_key(calls, client):
    response = client.get(BASE + "/studies?env_id=lab&ModalitiesInStudy=CT", headers={"accept": "application/dicom+json"})
    assert response.status_code == 200, response.text
    assert "env_id" not in calls[-1][1]["criteria"]


def test_uid_lists_and_includefield_all_at_every_level():
    parsed = qido.parse("studies", {"StudyInstanceUID": ["2.25.1\\2.25.2\\2.25.1"], "includefield": ["all"]}, {})
    assert parsed["payload"]["criteria"] == {"studyUid": ["2.25.1", "2.25.2"]}
    assert parsed["includeAll"] is True and "includeHeaders" not in parsed["payload"]
    single = qido.parse("instances", {"SOPClassUID": [CT]}, {})
    assert single["payload"]["criteria"] == {"sopClassUid": CT}
    scoped = qido.parse("series", {"StudyInstanceUID": [f"{STUDY}\\2.25.9"]}, {"study": STUDY})
    assert scoped["payload"]["criteria"] == {"studyUid": STUDY}
    with pytest.raises(qido.DicomWebError, match="agree"):
        qido.parse("series", {"StudyInstanceUID": ["2.25.8\\2.25.9"]}, {"study": STUDY})
    record = {"studyUid": STUDY, "patientId": "P1", "modalities": ["CT"]}
    assert qido.dataset("studies", record, include_all=True) == qido.dataset("studies", record)
