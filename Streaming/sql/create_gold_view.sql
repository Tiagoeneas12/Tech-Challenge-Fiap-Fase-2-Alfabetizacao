-- Última atualização simulada por recorte. O horário de produção define a ordem.
-- Todos os campos em português e snake_case.
CREATE OR REPLACE VIEW alfabetizacao_gold.indicadores_simulados AS
SELECT id_municipio, ano, serie, rede, valor_indicador AS taxa_alfabetizacao,
       id_evento, origem, produzido_em, ingerido_em, latencia_ms
FROM (
    SELECT *,
           row_number() OVER (
               PARTITION BY id_municipio, ano, serie, rede
               ORDER BY from_iso8601_timestamp(produzido_em) DESC, id_evento DESC
           ) AS posicao
    FROM alfabetizacao_streaming.eventos
    WHERE origem = 'simulado'
)
WHERE posicao = 1;
