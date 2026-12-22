"""
XML de NF-e mínimo para testes (só as tags que o pipeline lê).

O CPF é montado na hora a partir de 9 dígitos de exemplo (nada de CPF literal versionado:
política PRIV-09); o CNPJ é de exemplo.
"""
from typing import Iterable, Optional, Tuple

ItemXml = Tuple[str, str, str, str, str]  # (código, descrição, quantidade, valor unitário, valor total)


def cpf_ficticio(base: str) -> str:
    """CPF com dígitos verificadores válidos, calculados a partir dos 9 primeiros dígitos dados."""
    digits = [int(d) for d in base[:9]]
    for size in (9, 10):
        total = sum(d * w for d, w in zip(digits[:size], range(size + 1, 1, -1), strict=True))
        digits.append((total * 10 % 11) % 10)
    return "".join(str(d) for d in digits)


CPF_FICTICIO = cpf_ficticio("123456789")


def nfe_xml(chave: str, itens: Iterable[ItemXml], cpf: Optional[str] = CPF_FICTICIO,
            emissao: str = "2026-12-18T10:30:00-03:00") -> bytes:
    """Monta o XML de uma NF-e com os itens dados."""
    dets = "".join(
        f'<det nItem="{n}"><prod><cProd>{codigo}</cProd><xProd>{descricao}</xProd><qCom>{quantidade}</qCom>'
        f"<vUnCom>{unitario}</vUnCom><vProd>{total}</vProd></prod></det>"
        for n, (codigo, descricao, quantidade, unitario, total) in enumerate(itens, start=1)
    )
    dest = f"<dest><CPF>{cpf}</CPF></dest>" if cpf else "<dest><CNPJ>99888777000166</CNPJ></dest>"
    return (
        '<?xml version="1.0" encoding="UTF-8"?>'
        '<nfeProc xmlns="http://www.portalfiscal.inf.br/nfe"><NFe><infNFe Id="NFe' + chave + '" versao="4.00">'
        f"<ide><dhEmi>{emissao}</dhEmi></ide><emit><CNPJ>11222333000181</CNPJ></emit>{dest}{dets}"
        "</infNFe></NFe></nfeProc>"
    ).encode("utf-8")
