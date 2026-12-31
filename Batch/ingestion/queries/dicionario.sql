-- Bronze: cópia fiel da tabela oficial, com todas as colunas e os nomes originais.
-- Fonte: `basedosdados.br_inep_avaliacao_alfabetizacao.dicionario` (5 colunas, conferidas no
-- INFORMATION_SCHEMA em 29/12/2026). As colunas são listadas pelo nome, e não com o asterisco,
-- para que uma coluna nova na fonte não entre sem revisão.
-- Colunas técnicas (run_id, ingested_at, source_system, source_table) são acrescentadas no Python.
SELECT
  id_tabela,
  nome_coluna,
  chave,
  cobertura_temporal,
  valor
FROM `basedosdados.br_inep_avaliacao_alfabetizacao.dicionario`
