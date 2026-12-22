#!/usr/bin/env bash
# Como o esqueleto deste exemplo foi gerado pelo CLI do DaedalusPy 2.0.
#
# Rode numa pasta vazia em três partes:
#   ./gerar_esqueleto.sh            parte 1: lib, entidades, serviço e pipeline
#   (edições à mão, listadas no fim da parte 1)
#   PARTE=2 ./gerar_esqueleto.sh    parte 2: os outros steps e o check
#   PARTE=3 ./gerar_esqueleto.sh    parte 3 (2.1): NF-e arquivo a arquivo
#
# Depois da geração, o código de negócio foi preenchido à mão: regras das
# entidades, domínio e finalidades (LGPD), o serviço fake do ERP e o execute()
# e o teste de cada step.
set -euo pipefail

if [ "${PARTE:-1}" = "1" ]; then

daedaluspy create-lib corp_data

daedaluspy create-data PedidoVenda --tier raw --cloud azure --path-prefix meuerp/pedido_venda \
    --description "Itens de pedido de venda como chegam do ERP, um por linha." \
    --columns id_pedido:int,item:int,cliente_id:int,produto:str,quantidade:int,preco_unitario:decimal,desconto:decimal,status:str,data_pedido:date

daedaluspy create-data Cliente --tier raw --cloud azure --path-prefix meuerp/cliente \
    --description "Cadastro de clientes do ERP." \
    --columns id_cliente:int,cpf:str,nome:str,email:str,uf:str,data_cadastro:date --primary-key id_cliente

daedaluspy create-data VendaCliente --tier clear --cloud azure --path-prefix vendas/venda_cliente \
    --description "Vendas por cliente, uma linha por item de pedido válido." \
    --columns id_pedido:int,item:int,cliente_id:int,nome_cliente:str,uf:str,regiao:str,produto:str,quantidade:int,valor_bruto:decimal,desconto:decimal,valor_liquido:decimal,status:str,data_pedido:date \
    --primary-key id_pedido,item

daedaluspy create-service Meuerp --type api --models uf:str regiao:str

mkdir -p sparkJobsFiles
daedaluspy create-pipeline vendas VendaCliente --tier clear --output sparkJobsFiles \
    --sources pedidos=PedidoVenda clientes=Cliente

cat <<'FIM'
Edite à mão antes da parte 2:
  - steps.py, flowbuilder.py e tests/test_steps.py: CriaVendaCliente vira CriaVendaPorItem, com reads = ("pedidos",)
  - config.py: fonte "regioes": Source.service(MeuerpService.listar_regioes, client=meuerp, model=MeuerpModel)
    e a conexão "meuerp": MeuerpService
  - corp_data/service/api/meuerp/meuerp_service.py: o método listar_regioes()
Depois: PARTE=2 ./gerar_esqueleto.sh
FIM
exit 0
fi

if [ "${PARTE}" = "3" ]; then
daedaluspy create-data NotaFiscalXml --tier raw --cloud azure --extension xml --save-by file --path-prefix sefaz/nfe \
    --description "XML da NF-e como chega da SEFAZ, um arquivo por nota."
daedaluspy create-data ItemNotaFiscal --tier clear --cloud azure --save-by file --path-prefix fiscal/item_nota_fiscal \
    --description "Itens das NF-e, uma linha por item, um parquet por XML recebido." \
    --columns chave_nfe:str,numero_item:int,cnpj_emitente:str,cpf_destinatario:str,codigo_produto:str,descricao:str,quantidade:decimal,valor_unitario:decimal,valor_total:decimal,data_emissao:date \
    --primary-key chave_nfe,numero_item
# A fonte grava por arquivo: o create-pipeline gera Source.each_file e as duas decisões no Flow.
daedaluspy create-pipeline fiscal ItemNotaFiscal --tier clear --output sparkJobsFiles --sources notas=NotaFiscalXml
cat <<'FIM'
Edite à mão:
  - NotaFiscalXml: sem Columns (o XML é binário para a lib); domínio FISCAL
  - ItemNotaFiscal: CPF com Personal(Category.IDENTIFIER, purposes=[Purposes.ESCRITURACAO_FISCAL]),
    subject_key, Retention(years=5) e Freshness
  - governance/domains.py e purposes.py: FISCAL e ESCRITURACAO_FISCAL
  - steps.py: CriaItensDaNota (lê o XML com defusedxml) e ConfereTotalDoItem; testes com tests/nfe_exemplo.py
FIM
daedaluspy check
exit 0
fi

# Parte 2
daedaluspy create-step vendas_venda_cliente_clear RemovePedidosCancelados --description "Tira os pedidos cancelados."
daedaluspy create-step vendas_venda_cliente_clear RemoveItensDuplicados --description "Deixa uma linha por item de pedido."
daedaluspy create-step vendas_venda_cliente_clear AdicionaCliente --reads clientes --description "Junta nome e UF do cliente."
daedaluspy create-step vendas_venda_cliente_clear AdicionaRegiao --reads regioes --description "Junta a região da UF."
daedaluspy create-step vendas_venda_cliente_clear CalculaValorLiquido --description "Valor líquido = bruto - desconto."
daedaluspy create-step vendas_venda_cliente_clear PedidoSemCliente --description "Falha se algum pedido ficou sem cliente."

daedaluspy check
