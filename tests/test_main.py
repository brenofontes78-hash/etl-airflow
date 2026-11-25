import pandas as pd
import pytest

import main


def test_main_executa_as_etapas_na_ordem(monkeypatch):
    chamadas = []
    dataframe = pd.DataFrame({"coluna": [1]})

    monkeypatch.setattr(
        main, "extract_data", lambda: chamadas.append("extract") or dataframe
    )
    monkeypatch.setattr(
        main, "transform_data", lambda data: chamadas.append("transform") or data
    )
    monkeypatch.setattr(main, "validate_data", lambda data: chamadas.append("validate"))
    monkeypatch.setattr(main, "load_data", lambda data: chamadas.append("load"))

    main.main()

    assert chamadas == ["extract", "transform", "validate", "load"]


def test_main_propaga_erro_da_extracao(monkeypatch):
    def falhar():
        raise RuntimeError("falha simulada na extração")

    monkeypatch.setattr(main, "extract_data", falhar)

    with pytest.raises(RuntimeError, match="falha simulada"):
        main.main()
