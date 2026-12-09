# Deploy do portal na VPS (Dokploy)

*English summary at the end.*

O portal é um único container (`portal/Dockerfile`): FastAPI + DuckDB lendo os Parquet gold, mais o site estático. Na VPS KVM 1 (1 vCPU, 4 GB) ele usa poucas centenas de MB.

## 1. DNS

Registro **A** `dados` → IP da VPS (no domínio `joaorossini.com`). A raiz do domínio continua apontando para o site atual.

## 2. Aplicação no Dokploy

1. **Projects → Create project** `portfolio`.
2. **Create service → Application** `portal`.
3. **Provider: Git** → URL `https://github.com/CalilJoao/Portifolio_Engenharia_de_dados.git`, branch `main`, *build path* `/portal`. (Repositório público, sem credenciais. Se preferir, use o provider GitHub do Dokploy.)
4. **Build type: Dockerfile**, *Dockerfile path* `Dockerfile` (relativo ao build path).
5. **Domains → Add domain**: host `dados.joaorossini.com`, container port `8000`, HTTPS ligado, certificado **Let's Encrypt**.
6. **Deploy.** Teste: `https://dados.joaorossini.com/api/health`.

## 3. Deploy automático

- Com o provider GitHub do Dokploy: ligue **Autodeploy**; cada push na `main` reconstrói o container.
- Com o provider Git genérico: copie a **Deploy webhook URL** (aba *Deployments*) e cadastre como secret `DOKPLOY_DEPLOY_WEBHOOK` no GitHub. O workflow `data-refresh` chama o webhook sempre que publica dados novos.

## Recursos e segurança

- Imagem `python:3.12-slim`, usuário sem privilégios (uid 10001), `HEALTHCHECK` em `/api/health`.
- API somente leitura, consultas DuckDB parametrizadas, filtros validados (UF, produto, limites) e `Cache-Control` em todas as respostas.
- Sem segredos no container: os dados são públicos e vêm versionados no repositório.

---

### English summary

Point an `A` record `dados.joaorossini.com` to the VPS, create a Dokploy application from the public Git repository (build path `/portal`, Dockerfile build), add the domain with Let's Encrypt on container port 8000, and enable autodeploy (GitHub provider) or store the deploy webhook as the `DOKPLOY_DEPLOY_WEBHOOK` GitHub secret.
