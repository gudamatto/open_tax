# Databricks notebooks — Open Tax

> Status report revisado em 23/12/2026. Os percentuais históricos foram removidos porque não representam uma validação atual do pipeline.

## Fluxos

| Módulo | Objetivo | Observação operacional |
| --- | --- | --- |
| 000–002 | Setup do catálogo, tabelas auxiliares e XSD | Validar catálogo, schema e paths no workspace |
| 100–102 | NF-e: massa de teste, Bronze e Silver | Bronze usa Auto Loader; Silver ainda executa cargas de snapshot |
| 120–122 | SPED EFD: massa de teste, Bronze e Silver | Validar alinhamento entre campos do layout e valores de cada registro |

## Persistência do Auto Loader

O notebook `101-Ingest-NFe_bronze.py` recebe os parâmetros `input_path`, `control_path` e `target_table`. O caminho padrão de controle é `/Volumes/tax/landing/nfe_xml/_control`, dentro do Volume usado pela landing.

Antes da execução:
1. Confirme que o Unity Catalog Volume existe e que o principal de execução tem permissão de leitura/escrita.
2. Mantenha schema e checkpoint em armazenamento persistente e compartilhado entre execuções.
3. Não apague o checkpoint para “reiniciar” a carga sem um plano explícito de replay; isso pode reprocessar arquivos.
4. Para reprocessamento controlado, use um checkpoint novo e uma tabela/estratégia de deduplicação deliberada.

## Silver, idempotência e qualidade

As tabelas Silver atuais usam `CREATE OR REPLACE TABLE`, portanto são cargas de snapshot e não devem ser tratadas como MERGE incremental. A conversão para MERGE exige chaves naturais estáveis e validadas:
- NF-e: definir chave do documento e identificador do item (não assumir que código do produto identifica uma linha).
- SPED: definir chave por arquivo, bloco, registro e sequência; preservar registros sem layout correspondente em uma camada de quarentena.
- Validar duplicidade, chaves fiscais, CNPJ/CPF, NCM, CFOP, CST, totais e registros órfãos antes de publicar Silver.

## Execução e validação

Os notebooks dependem de Databricks Runtime, Unity Catalog, tabelas de metadados e permissões do workspace. A validação automatizada no GitHub verifica sintaxe Python exportada; ela não substitui testes de execução no Databricks.
