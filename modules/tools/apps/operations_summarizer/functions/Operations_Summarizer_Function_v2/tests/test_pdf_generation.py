from pdf_generation import _infer_fusion_domain


def test_infer_fusion_domain_exact_cluster_host() -> None:
    # Arrange
    # Act & Assert
    assert _infer_fusion_domain("plain", "api.cognitedata.com", "") == "fusion.cognite.com"


def test_infer_fusion_domain_rejects_lookalike_cluster_host() -> None:
    # Arrange
    # Act & Assert
    assert _infer_fusion_domain("plain", "evil-api.cognitedata.com.attacker.io", "") is None
