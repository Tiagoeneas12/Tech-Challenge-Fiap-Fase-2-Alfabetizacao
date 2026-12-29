-- Bronze: cópia fiel da tabela oficial, com todas as colunas e os nomes originais.
-- Fonte: `basedosdados.br_inep_avaliacao_alfabetizacao.municipio` (15 colunas, conferidas no
-- INFORMATION_SCHEMA em 29/12/2026). As colunas são listadas pelo nome, e não com o asterisco,
-- para que uma coluna nova na fonte não entre sem revisão.
-- Colunas técnicas (run_id, ingested_at, source_system, source_table) são acrescentadas no Python.
SELECT
  ano,
  id_municipio,
  serie,
  rede,
  taxa_alfabetizacao,
  media_portugues,
  proporcao_aluno_nivel_0,
  proporcao_aluno_nivel_1,
  proporcao_aluno_nivel_2,
  proporcao_aluno_nivel_3,
  proporcao_aluno_nivel_4,
  proporcao_aluno_nivel_5,
  proporcao_aluno_nivel_6,
  proporcao_aluno_nivel_7,
  proporcao_aluno_nivel_8
FROM `basedosdados.br_inep_avaliacao_alfabetizacao.municipio`
