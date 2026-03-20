import pandas as pd
import plotly.express as px
import streamlit as st
import trino

# ---------------------------------------------------------------------------
# Configuração da página
# ---------------------------------------------------------------------------

st.set_page_config(
    page_title="OpenDataStack – Gold Dashboard",
    page_icon="📊",
    layout="wide",
)

st.title("📊 OpenDataStack – Gold Layer Dashboard")
st.caption("Consultas em tempo real via Trino → Iceberg (camada gold)")

# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------

# valor armazenado como "R$ 2.523,19" → remove prefixo, remove ponto milhar, troca vírgula decimal por ponto
VALOR_NUM = "CAST(REPLACE(REPLACE(REPLACE(valor, 'R$ ', ''), '.', ''), ',', '.') AS DOUBLE)"
# data_venda armazenada como "dd/MM/yyyy"
DATA_PARSE = "date_parse(data_venda, '%d/%m/%Y')"


def _brl(value: float) -> str:
    """Formata um float como moeda brasileira."""
    formatted = f"{value:,.2f}".replace(",", "X").replace(".", ",").replace("X", ".")
    return f"R$ {formatted}"


@st.cache_data(ttl=30)
def query(sql: str) -> pd.DataFrame:
    conn = trino.dbapi.connect(
        host="trino",
        port=8080,
        user="admin",
        catalog="iceberg",
        schema="gold",
    )
    try:
        cur = conn.cursor()
        cur.execute(sql)
        cols = [d[0] for d in cur.description]
        return pd.DataFrame(cur.fetchall(), columns=cols)
    finally:
        conn.close()


# ---------------------------------------------------------------------------
# Carga dos dados para cards
# ---------------------------------------------------------------------------

try:
    df_total = query(f"SELECT COALESCE(SUM({VALOR_NUM}), 0) AS total FROM big_table")
    df_top_vendedor = query(f"""
        SELECT nome_vendedor, SUM({VALOR_NUM}) AS total
        FROM big_table
        GROUP BY nome_vendedor
        ORDER BY total DESC
        LIMIT 1
    """)
    df_top_cliente = query(f"""
        SELECT nome_cliente, SUM({VALOR_NUM}) AS total
        FROM big_table
        GROUP BY nome_cliente
        ORDER BY total DESC
        LIMIT 1
    """)
except Exception as exc:
    st.error(f"Erro ao conectar no Trino: {exc}")
    st.stop()

# ---------------------------------------------------------------------------
# Cards de métricas
# ---------------------------------------------------------------------------

total_geral = float(df_total["total"].iloc[0])
top_vendedor = df_top_vendedor["nome_vendedor"].iloc[0] if not df_top_vendedor.empty else "—"
top_cliente = df_top_cliente["nome_cliente"].iloc[0] if not df_top_cliente.empty else "—"

c1, c2, c3 = st.columns(3)
c1.metric("💰 Total Vendas", _brl(total_geral))
c2.metric("🏆 Top 1 Vendedor", top_vendedor)
c3.metric("⭐ Top 1 Cliente", top_cliente)

st.divider()

# ---------------------------------------------------------------------------
# Gráficos — linha 1: Top 5 Clientes | Top 5 Vendedores
# ---------------------------------------------------------------------------

col_a, col_b = st.columns(2)

df_cli = query(f"""
    SELECT nome_cliente, SUM({VALOR_NUM}) AS total
    FROM big_table
    GROUP BY nome_cliente
    ORDER BY total DESC
    LIMIT 5
""")
df_cli["total"] = df_cli["total"].astype(float)

with col_a:
    st.subheader("👤 Top 5 Clientes – Total Comprado")
    fig = px.bar(
        df_cli, x="total", y="nome_cliente", orientation="h",
        labels={"total": "Total (R$)", "nome_cliente": "Cliente"},
        color="total", color_continuous_scale="Blues",
        text=df_cli["total"].apply(_brl),
    )
    fig.update_layout(yaxis=dict(autorange="reversed"), coloraxis_showscale=False)
    fig.update_traces(textposition="outside")
    st.plotly_chart(fig, use_container_width=True)

df_vend = query(f"""
    SELECT nome_vendedor, SUM({VALOR_NUM}) AS total
    FROM big_table
    GROUP BY nome_vendedor
    ORDER BY total DESC
    LIMIT 5
""")
df_vend["total"] = df_vend["total"].astype(float)

with col_b:
    st.subheader("🤝 Top 5 Vendedores – Total Vendido")
    fig = px.bar(
        df_vend, x="total", y="nome_vendedor", orientation="h",
        labels={"total": "Total (R$)", "nome_vendedor": "Vendedor"},
        color="total", color_continuous_scale="Greens",
        text=df_vend["total"].apply(_brl),
    )
    fig.update_layout(yaxis=dict(autorange="reversed"), coloraxis_showscale=False)
    fig.update_traces(textposition="outside")
    st.plotly_chart(fig, use_container_width=True)

# ---------------------------------------------------------------------------
# Gráfico — Valor de vendas por Mês/Ano
# ---------------------------------------------------------------------------

df_mes = query(f"""
    SELECT
        format_datetime({DATA_PARSE}, 'yyyy-MM') AS mes_ano,
        SUM({VALOR_NUM}) AS total
    FROM big_table
    WHERE data_venda IS NOT NULL
    GROUP BY 1
    ORDER BY 1
""")
df_mes["total"] = df_mes["total"].astype(float)

st.subheader("📅 Valor de Vendas por Mês/Ano")
fig_mes = px.area(
    df_mes, x="mes_ano", y="total", markers=True,
    labels={"mes_ano": "Mês/Ano", "total": "Total (R$)"},
    color_discrete_sequence=["#636EFA"],
)
fig_mes.update_traces(
    hovertemplate="<b>%{x}</b><br>Total: %{y:,.2f}<extra></extra>"
)
st.plotly_chart(fig_mes, use_container_width=True)

# ---------------------------------------------------------------------------
# Gráfico — Total vendido por mês por vendedor
# ---------------------------------------------------------------------------

df_vend_mes = query(f"""
    SELECT
        format_datetime({DATA_PARSE}, 'yyyy-MM') AS mes_ano,
        nome_vendedor,
        SUM({VALOR_NUM}) AS total
    FROM big_table
    WHERE data_venda IS NOT NULL
    GROUP BY 1, 2
    ORDER BY 1
""")
df_vend_mes["total"] = df_vend_mes["total"].astype(float)

st.subheader("📈 Total Vendido por Mês por Vendedor")
fig_vm = px.line(
    df_vend_mes, x="mes_ano", y="total", color="nome_vendedor", markers=True,
    labels={"mes_ano": "Mês/Ano", "total": "Total (R$)", "nome_vendedor": "Vendedor"},
)
fig_vm.update_traces(
    hovertemplate="<b>%{fullData.name}</b><br>%{x}: %{y:,.2f}<extra></extra>"
)
st.plotly_chart(fig_vm, use_container_width=True)
