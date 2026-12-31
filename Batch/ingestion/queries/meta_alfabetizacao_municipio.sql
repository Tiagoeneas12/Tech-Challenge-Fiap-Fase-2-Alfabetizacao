-- Bronze: cópia fiel da tabela oficial, com todas as colunas e os nomes originais.
-- Fonte: `basedosdados.br_inep_avaliacao_alfabetizacao.meta_alfabetizacao_municipio` (13 colunas, conferidas no
-- INFORMATION_SCHEMA em 29/12/2026). As colunas são listadas pelo nome, e não com o asterisco,
-- para que uma coluna nova na fonte não entre sem revisão.
-- Colunas técnicas (run_id, ingested_at, source_system, source_table) são acrescentadas no Python.
SELECT
  ano,
  id_municipio,
  rede,
  taxa_alfabetizacao,
  meta_alfabetizacao_2024,
  meta_alfabetizacao_2025,
  meta_alfabetizacao_2026,
  meta_alfabetizacao_2027,
  meta_alfabetizacao_2028,
  meta_alfabetizacao_2029,
  meta_alfabetizacao_2030,
  nivel_alfabetizacao,
  percentual_participacao
FROM `basedosdados.br_inep_avaliacao_alfabetizacao.meta_alfabetizacao_municipio`
