#!/usr/bin/env Rscript

# ==============================================================================
# AzTU KARYERA RADARI — UNIFIED AUTOMATED PIPELINE
# Pipeline: SCRAPE -> DEDUP -> TAG -> WEB (radar_data.js) -> ARCHIVE -> TELEGRAM
# Designed to run both locally and hands-free on GitHub Actions
# ==============================================================================

suppressPackageStartupMessages({
  library(httr2)
  library(jsonlite)
  library(dplyr)
  library(tidyr)
  library(readr)
  library(stringr)
  library(purrr)
  library(tibble)
  library(lubridate)
})

# Load local .Renviron if running on your laptop (GitHub Actions uses Secrets)
if (file.exists(".Renviron")) readRenviron(".Renviron")

# ==============================================================================
# 1. CONFIGURATION
# ==============================================================================

BOT_TOKEN <- Sys.getenv("TELEGRAM_BOT_TOKEN")
CHAT_ID   <- Sys.getenv("TELEGRAM_CHAT_ID")
if (!nzchar(CHAT_ID)) CHAT_ID <- "-1005642488829"

# Verified Telegram Topic IDs
TOPIC_MAP <- c(
  "Təcrübə Proqramları & Junior"                     = 2L,
  "İnformasiya Texnologiyaları və Telekommunikasiya" = 3L,
  "Energetika"                                       = 4L,
  "Maşınqayırma və Metallurgiya"                     = 5L,
  "Nəqliyyat və Logistika"                           = 6L,
  "İqtisadiyyat və Menecment"                        = 7L
)

# Safety cap: maximum cards posted per topic in a single automated run
# Prevents flooding students on Day 1 while still saving ALL active vacancies
# to posted_history.csv so older listings are never re-sent later.
MAX_POSTS_PER_TOPIC <- 5L

# Set to FALSE to update only website + archive without sending Telegram posts
ENABLE_TELEGRAM <- nzchar(BOT_TOKEN)

HISTORY_FILE <- "posted_history.csv"
ARCHIVE_FILE <- "aztu_archive.csv"

TODAY_BAKU <- as.Date(with_tz(Sys.time(), "Asia/Baku"))

# ==============================================================================
# 2. HELPER FUNCTIONS
# ==============================================================================

to_clean_lower <- function(x) {
  x %>%
    replace_na("") %>%
    str_to_lower() %>%
    str_replace_all("\u0307", "")
}

clean_html <- function(x) {
  x %>%
    as.character() %>%
    replace_na("") %>%
    str_replace_all("<[^>]+>", " ") %>%
    str_replace_all("&nbsp;|&ndash;|&mdash;|&bull;", " ") %>%
    str_replace_all("&uuml;", "ü") %>%
    str_replace_all("&ouml;", "ö") %>%
    str_replace_all("&ccedil;", "ç") %>%
    str_replace_all("&rsquo;|&#39;", "'") %>%
    str_squish()
}

norm_key <- function(x) {
  x %>%
    to_clean_lower() %>%
    str_replace_all("[^a-z0-9əöüğçşıа-яё]+", " ") %>%
    str_squish()
}

format_salary <- function(s_min, s_max, fallback_text) {
  case_when(
    !is.na(s_min) & !is.na(s_max) & s_min > 0 & s_max > s_min ~ paste0(round(s_min), " - ", round(s_max), " AZN"),
    !is.na(s_min) & s_min > 0 ~ paste0(round(s_min), " AZN"),
    !is.na(s_max) & s_max > 0 ~ paste0(round(s_max), " AZN-dək"),
    !is.na(fallback_text) & fallback_text != "" ~ as.character(fallback_text),
    TRUE ~ "Razılaşma yolu ilə"
  )
}

fmt_azn <- function(x) {
  format(round(x), big.mark = ",", trim = TRUE)
}

escape_html <- function(x) {
  x %>%
    as.character() %>%
    replace_na("") %>%
    str_replace_all("&", "&amp;") %>%
    str_replace_all("<", "&lt;") %>%
    str_replace_all(">", "&gt;")
}

flatten_list_cols <- function(df) {
  df %>%
    mutate(across(where(is.list), ~ map_chr(.x, function(el) {
      if (is.null(el) || length(el) == 0) return("")
      paste(as.character(unlist(el)), collapse = ", ")
    })))
}

# ==============================================================================
# 3. LIVE SCRAPERS (SAFE WITH ERROR HANDLING PER PORTAL)
# ==============================================================================

scrape_smartjob <- function(max_pages = 30L) {
  cat("\n[1/3] Scraping SmartJob.az...\n")
  batches <- list()
  for (p in seq_len(max_pages)) {
    Sys.sleep(0.8)
    url <- paste0("https://smartjob.az/api/jobs?page=", p, "&limit=20")
    resp <- request(url) %>%
      req_headers(`User-Agent` = "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36") %>%
      req_timeout(20) %>%
      req_error(is_error = function(r) FALSE) %>%
      req_perform()

    if (resp_status(resp) != 200) {
      cat("  SmartJob stopped at page", p, "(HTTP", resp_status(resp), ")\n")
      break
    }

    parsed <- resp_body_json(resp, simplifyVector = TRUE)
    chunk <- if ("data" %in% names(parsed)) as_tibble(parsed$data) else as_tibble(parsed)
    if (nrow(chunk) == 0) break

    if ("jobs" %in% names(chunk)) {
      chunk <- chunk %>% unpack(cols = jobs)
    }
    if (nrow(chunk) == 0) break
    batches[[length(batches) + 1L]] <- flatten_list_cols(chunk)

    if ("pageCount" %in% names(chunk)) {
      pc <- suppressWarnings(as.integer(chunk$pageCount[1]))
      if (!is.na(pc) && p >= pc) break
    }
  }

  raw_df <- bind_rows(batches)
  cat("  SmartJob raw rows:", nrow(raw_df), "\n")
  if (nrow(raw_df) == 0) return(list(raw_n = 0L, clean = tibble()))

  clean_df <- raw_df %>%
    distinct(id, .keep_all = TRUE) %>%
    mutate(
      source      = "SmartJob",
      source_prio = 1L,
      source_id   = as.character(id),
      title       = str_squish(replace_na(as.character(title), "")),
      company     = str_squish(replace_na(as.character(company), "")),
      city        = replace_na(as.character(city), "Bakı"),
      experience  = replace_na(as.character(experience), ""),
      salary_min  = na_if(suppressWarnings(as.numeric(salaryMin)), 0),
      salary_max  = na_if(suppressWarnings(as.numeric(salaryMax)), 0),
      salary_text = format_salary(salary_min, salary_max, as.character(salary)),
      posted_date = as.Date(ymd_hms(as.character(publishedAt), quiet = TRUE)),
      deadline    = replace_na(as.character(deadline), ""),
      skills_raw  = if ("skills" %in% names(.)) replace_na(as.character(skills), "") else "",
      full_text   = paste(title, skills_raw, experience),
      url         = paste0("https://smartjob.az/vacancy/", slug)
    ) %>%
    select(source, source_prio, source_id, title, company, city, experience,
           salary_min, salary_max, salary_text, posted_date, deadline,
           skills_raw, full_text, url)

  list(raw_n = nrow(raw_df), clean = clean_df)
}

scrape_jobsearch <- function(max_pages = 120L) {
  cat("\n[2/3] Scraping JobSearch.az...\n")
  base_req <- request("https://www.jobsearch.az/api-az/vacancies-az") %>%
    req_headers(
      `User-Agent`       = "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/124.0.0.0 Safari/537.36",
      `Accept`           = "application/json",
      `X-Requested-With` = "XMLHttpRequest"
    ) %>%
    req_url_query(hl = "az") %>%
    req_timeout(20) %>%
    req_error(is_error = function(r) FALSE)

  batches <- list()
  for (p in seq_len(max_pages)) {
    resp <- base_req %>% req_url_query(page = p) %>% req_perform()
    if (resp_status(resp) != 200) {
      cat("  JobSearch stopped at page", p, "(HTTP", resp_status(resp), ")\n")
      break
    }

    parsed <- resp_body_json(resp, simplifyVector = TRUE)
    chunk <- parsed$items
    if (is.null(chunk) || length(chunk) == 0 || (is.data.frame(chunk) && nrow(chunk) == 0)) {
      break
    }

    chunk <- as_tibble(chunk) %>%
      mutate(across(any_of("view_count"), as.character))
    if ("company" %in% names(chunk) && is.data.frame(chunk$company)) {
      chunk <- chunk %>% unpack(cols = company, names_sep = "_")
    }
    batches[[length(batches) + 1L]] <- flatten_list_cols(chunk)
    Sys.sleep(runif(1, 0.7, 1.5))
  }

  raw_df <- bind_rows(batches)
  cat("  JobSearch raw rows:", nrow(raw_df), "\n")
  if (nrow(raw_df) == 0) return(list(raw_n = 0L, clean = tibble()))

  clean_df <- raw_df %>%
    distinct(id, .keep_all = TRUE) %>%
    mutate(
      source      = "JobSearch",
      source_prio = 3L,
      source_id   = as.character(id),
      title       = str_squish(replace_na(as.character(title), "")),
      company     = str_squish(replace_na(as.character(company_title), "")),
      city        = "Bakı",
      experience  = "",
      salary_min  = na_if(suppressWarnings(as.numeric(salary)), 0),
      salary_max  = salary_min,
      salary_text = format_salary(salary_min, salary_max, "Razılaşma yolu ilə"),
      posted_date = as.Date(ymd_hms(as.character(created_at), quiet = TRUE)),
      deadline    = "",
      skills_raw  = "",
      full_text   = title,
      url         = paste0("https://www.jobsearch.az/vacancies/", slug)
    ) %>%
    select(source, source_prio, source_id, title, company, city, experience,
           salary_min, salary_max, salary_text, posted_date, deadline,
           skills_raw, full_text, url)

  list(raw_n = nrow(raw_df), clean = clean_df)
}

scrape_boss <- function(max_batches = 45L) {
  cat("\n[3/3] Scraping Boss.az...\n")
  graphql_query <- "fragment vacancyCardFields on Vacancy {
    bumpedAt categoryId description id location name positionName
    requirements responsibilities salaryFrom salaryTo status
  }
  fragment pageInfoFields on PageInfo { endCursor hasNextPage }
  query Vacancies($filter: AdFilter, $after: String, $first: Int, $sortBy: AdSortByEnum) {
    vacancies(filter: $filter, after: $after, first: $first, sortBy: $sortBy) {
      nodes { ...vacancyCardFields }
      pageInfo { ...pageInfoFields }
    }
  }"

  base_req <- request("https://boss.az/graphql") %>%
    req_headers(
      `User-Agent`   = "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/124.0.0.0 Safari/537.36",
      `Content-Type` = "application/json",
      `Accept`       = "application/json"
    ) %>%
    req_timeout(20) %>%
    req_error(is_error = function(r) FALSE)

  batches <- list()
  has_next <- TRUE
  cursor <- NULL
  b <- 1L

  while (isTRUE(has_next) && b <= max_batches) {
    payload <- list(
      operationName = "Vacancies",
      variables = list(
        filter = list(salaryFrom = 0, salaryTo = 80000),
        sortBy = "RECOMMENDED",
        first  = 24,
        after  = cursor
      ),
      query = graphql_query
    )

    resp <- base_req %>% req_body_json(payload, auto_unbox = TRUE) %>% req_perform()
    if (resp_status(resp) != 200) {
      cat("  Boss.az stopped at batch", b, "(HTTP", resp_status(resp), ")\n")
      break
    }

    parsed <- resp_body_json(resp, simplifyVector = TRUE)
    vdata <- parsed$data$vacancies
    if (is.null(vdata) || length(vdata$nodes) == 0 || nrow(as_tibble(vdata$nodes)) == 0) break

    batches[[length(batches) + 1L]] <- flatten_list_cols(as_tibble(vdata$nodes))
    has_next <- isTRUE(vdata$pageInfo$hasNextPage)
    cursor   <- vdata$pageInfo$endCursor
    b <- b + 1L
    Sys.sleep(0.8)
  }

  raw_df <- bind_rows(batches)
  cat("  Boss.az raw rows:", nrow(raw_df), "\n")
  if (nrow(raw_df) == 0) return(list(raw_n = 0L, clean = tibble()))

  clean_df <- raw_df %>%
    distinct(id, .keep_all = TRUE) %>%
    mutate(
      source      = "Boss.az",
      source_prio = 2L,
      source_id   = as.character(id),
      title       = str_squish(replace_na(as.character(positionName), "")),
      company     = str_squish(replace_na(as.character(name), "")),
      city        = replace_na(as.character(location), "Bakı"),
      experience  = "",
      salary_min  = na_if(suppressWarnings(as.numeric(salaryFrom)), 0),
      salary_max  = na_if(suppressWarnings(as.numeric(salaryTo)), 0),
      salary_text = format_salary(salary_min, salary_max, "Razılaşma yolu ilə"),
      posted_date = as.Date(ymd_hms(as.character(bumpedAt), quiet = TRUE)),
      deadline    = "",
      skills_raw  = "",
      full_text   = paste(title, clean_html(requirements), clean_html(description)),
      url         = paste0("https://boss.az/vacancies/", id)
    ) %>%
    select(source, source_prio, source_id, title, company, city, experience,
           salary_min, salary_max, salary_text, posted_date, deadline,
           skills_raw, full_text, url)

  list(raw_n = nrow(raw_df), clean = clean_df)
}

safe_scrape <- function(fn, label) {
  tryCatch(
    fn(),
    error = function(e) {
      cat("  [WARNING]", label, "failed:", conditionMessage(e), "\n")
      list(raw_n = 0L, clean = tibble())
    }
  )
}

res_sj <- safe_scrape(scrape_smartjob, "SmartJob.az")
res_js <- safe_scrape(scrape_jobsearch, "JobSearch.az")
res_bs <- safe_scrape(scrape_boss, "Boss.az")

total_raw_rows <- res_sj$raw_n + res_js$raw_n + res_bs$raw_n
all_clean <- bind_rows(res_sj$clean, res_bs$clean, res_js$clean)

if (nrow(all_clean) == 0) {
  stop("All 3 portals returned 0 vacancies. Aborting so existing radar_data.js is not overwritten.")
}

master_jobs <- all_clean %>%
  mutate(dedup_key = paste0(norm_key(company), "||", norm_key(title))) %>%
  arrange(source_prio, desc(posted_date)) %>%
  distinct(dedup_key, .keep_all = TRUE)

cat("\nUnified unique vacancies across all portals:", nrow(master_jobs), "\n")

# ==============================================================================
# 4. AZTU 5-FACULTY CLASSIFICATION & DYNAMIC BENCHMARKS
# ==============================================================================

noise_pattern <- paste(
  "xadimə|təmizlik|aşpaz|ofisiant|barista|barmen|qabyuyan|fəhlə|mühafizə",
  "sürücü|kuryer|satıcı|kassir|merçendayzer|merchandiser|resepşn|reception",
  "qəbulçu|bərbər|dərzi|manikür|pedikür|masaj|dayə|həkim|tibb bacısı",
  "stomatoloq|əczaçı|avtoyuyucu|moyka|vinil ustası|plyonka|şirniyyatçı",
  "çörəkçi|qəssab|bağban|komendant|qapıçı|yükdaşıyan|anbardar",
  "call center|çağrı mərkəzi|operator-kassir",
  sep = "|"
)

faculty_rules <- list(
  "İnformasiya Texnologiyaları və Telekommunikasiya" = paste(
    "developer|proqramçı|proqramlaşdırma|proqram təminatı|software",
    "frontend|front-end|backend|back-end|fullstack|full-stack|devops",
    "qa engineer|qa / test|test mühəndis|kibertəhlükəsizlik|cybersecurity",
    "information security|informasiya təhlükəsizliyi|sistem admin|system admin",
    "sysadmin|şəbəkə admin|network engineer|telekommunikasiya|telecom",
    "help\\s?desk|it business analyst|system integration|sistem inteqrasiya",
    "\\bdba\\b|\\bapi\\b|data analyst|data analitik|data scientist|data engineer",
    "məlumat analitik|bi developer|power bi|database|verilənlər bazası",
    "\\bsql\\b|python|\\bjava\\b|c#|\\.net|react|angular|node\\.?js|linux|cloud",
    "scrum|ui/ux|ux/ui|mobile developer|\\bit\\b.*(mütəxəssis|specialist|dəstək|support|menecer|manager|mühəndis|engineer|layihə)",
    sep = "|"
  ),
  "Energetika" = paste(
    "energetik|elektroenergetik|elektrik mühəndis|elektrik işləri|elektrik-texnik",
    "elektromexanik|electrical engineer|power systems|rele mühafiz",
    "yüksək gərginlik|bərpa olunan enerji|günəş panel|elektronika mühəndis",
    "elektronika üzrə|zəif axın|yarımstansiya|substation|enerji menecer",
    sep = "|"
  ),
  "Maşınqayırma və Metallurgiya" = paste(
    "maşın mühəndis|mexanika mühəndis|mechanical engineer|mexanik mühəndis",
    "robototexnika|robotics|mexatronika|mechatronics|avtomatika|automation engineer",
    "scada|\\bplc\\b|cihazqayırma|instrumentation|kip və a|sənaye mühəndis",
    "industrial engineer|istehsalat mühəndis|production engineer|qida mühəndis",
    "autocad|solidworks|\\bcnc\\b|avadanlıq.*mühəndis|hvac.*mühəndis|istilik.*mühəndis",
    "texniki ofis mühəndis|planlama mühəndis|smeta mühəndis|texniki mühəndis",
    "sahə mühəndis|layihə.*mühəndis|project engineer|metallurq|metallurgiya",
    "materialşünas|material mühəndis|materials engineer|qaynaq mühəndis",
    "welding engineer|\\bndt\\b|korroziya|corrosion|qa/qc|keyfiyyətə nəzarət",
    "quality.*engineer|quality.*manager|mədən mühəndis|mining|kimya mühəndis",
    "process engineer|sətəm|\\bhse\\b|əməyin mühafizəsi|ekologiya|environmental",
    sep = "|"
  ),
  "Nəqliyyat və Logistika" = paste(
    "logistika|logistics|təchizat|supply chain|satınalma|procurement",
    "nəqliyyat mühəndis|transport engineer|gömrük|customs|ekspeditor|freight",
    "anbar.*(menecer|müdir|rəhbər|mütəxəssis)|warehouse manager|fleet|sap mm|qatar maşinist",
    sep = "|"
  ),
  "İqtisadiyyat və Menecment" = paste(
    "mühasib|accountant|maliyyə|finance|financial|audit|vergi|tax|iqtisadçı|economist",
    "biznes analitik|business analyst|məhsul analitik|product analyst",
    "layihə menecer|project manager|product manager|məhsul menecer",
    "risk menecer|risklərin idarə|kredit.*mütəxəssis|bank.*mütəxəssis",
    "b2b satış|b4b|korporativ satış|biznesin inkişafı|business development",
    "marketinq.*(menecer|mütəxəssis|rəhbər)|marketing.*(manager|specialist)",
    "brend menecer|insan resursları|hr (menecer|mütəxəssis|specialist|manager|business partner)",
    "acca|ifrs|cima|cfa",
    sep = "|"
  )
)

intern_pattern <- paste(
  "təcrübəçi|təcrübə proqram|məzun.*proqram|\\bintern\\b|internship|trainee",
  "junior|təcrübəsiz|0-1 il|0 - 1|tələbə|stajyer|staj",
  "kiçik mütəxəssis|kiçik mühasib|kiçik analitik|kiçik mühəndis",
  sep = "|"
)

extract_badges <- function(text) {
  txt <- to_clean_lower(text)
  badges <- c(
    if (str_detect(txt, "\\bsql\\b|postgres|mysql|oracle")) "SQL",
    if (str_detect(txt, "python")) "Python",
    if (str_detect(txt, "\\bjava\\b|c#|\\.net")) "Java/C#",
    if (str_detect(txt, "docker|kubernetes|\\bgit\\b|ci/cd|devops")) "DevOps/Git",
    if (str_detect(txt, "autocad|solidworks")) "AutoCAD/CAD",
    if (str_detect(txt, "\\b1c\\b|\\b1с\\b")) "1C",
    if (str_detect(txt, "\\bsap\\b|\\berp\\b")) "ERP/SAP",
    if (str_detect(txt, "excel|ms office|microsoft office")) "MS Excel/Office",
    if (str_detect(txt, "power bi|tableau")) "Power BI",
    if (str_detect(txt, "acca|ifrs|cfa|cima")) "ACCA/IFRS",
    if (str_detect(txt, "ingilis|english")) "EN",
    if (str_detect(txt, "rus dili|russian")) "RU"
  )
  paste(badges, collapse = ", ")
}

classify_faculties <- function(title, skills_raw) {
  t_low <- to_clean_lower(title)
  if (str_detect(t_low, noise_pattern)) return("EXCLUDE")

  matched <- names(faculty_rules)[map_lgl(faculty_rules, ~ str_detect(t_low, .x))]
  if (length(matched) == 0 && nzchar(skills_raw)) {
    sk_low <- to_clean_lower(skills_raw)
    matched <- names(faculty_rules)[map_lgl(faculty_rules, ~ str_detect(sk_low, .x))]
  }

  if (length(matched) == 0) return("OTHER")
  paste(matched, collapse = " | ")
}

aztu_jobs <- master_jobs %>%
  mutate(
    faculties        = map2_chr(title, skills_raw, classify_faculties),
    primary_faculty  = str_trim(str_extract(faculties, "^[^|]+")),
    is_intern_junior = str_detect(to_clean_lower(paste(title, experience)), intern_pattern),
    badges           = map_chr(full_text, extract_badges),
    has_salary       = salary_text != "Razılaşma yolu ilə",
    salary_mid       = case_when(
      !is.na(salary_min) & !is.na(salary_max) ~ (salary_min + salary_max) / 2,
      !is.na(salary_min) ~ salary_min,
      !is.na(salary_max) ~ salary_max,
      TRUE ~ NA_real_
    )
  ) %>%
  filter(!faculties %in% c("EXCLUDE", "OTHER"))

faculty_benchmarks <- aztu_jobs %>%
  filter(!is.na(salary_mid)) %>%
  group_by(primary_faculty) %>%
  summarise(
    disclosed_n = n(),
    q25         = quantile(salary_mid, 0.25, na.rm = TRUE),
    med_salary  = median(salary_mid, na.rm = TRUE),
    q75         = quantile(salary_mid, 0.75, na.rm = TRUE),
    .groups = "drop"
  ) %>%
  mutate(
    market_benchmark = paste0("Sektor medianı: ", fmt_azn(med_salary), " AZN")
  )

aztu_jobs <- aztu_jobs %>%
  left_join(faculty_benchmarks %>% select(primary_faculty, market_benchmark), by = "primary_faculty") %>%
  mutate(market_benchmark = replace_na(market_benchmark, "Kifayət qədər əməkhaqqı məlumatı yoxdur"))

cat("AzTU-relevant vacancies:", nrow(aztu_jobs),
    "| Intern/Junior:", sum(aztu_jobs$is_intern_junior), "\n")

# ==============================================================================
# 5. EXPORT WEB DASHBOARD DATA (radar_data.js — OVERWRITES WITH ACTIVE JOBS)
# ==============================================================================

all_facs_tbl <- tibble(faculty = names(faculty_rules))

web_faculty_stats <- all_facs_tbl %>%
  left_join(
    aztu_jobs %>%
      group_by(faculty = primary_faculty) %>%
      summarise(
        total         = n(),
        intern_junior = sum(is_intern_junior, na.rm = TRUE),
        disclosed_n   = sum(!is.na(salary_mid)),
        median_salary = if_else(disclosed_n > 0, round(median(salary_mid, na.rm = TRUE)), NA_real_),
        q25           = if_else(disclosed_n > 0, round(quantile(salary_mid, 0.25, na.rm = TRUE)), NA_real_),
        q75           = if_else(disclosed_n > 0, round(quantile(salary_mid, 0.75, na.rm = TRUE)), NA_real_),
        .groups       = "drop"
      ),
    by = "faculty"
  ) %>%
  mutate(
    total         = replace_na(total, 0L),
    intern_junior = replace_na(intern_junior, 0L),
    disclosed_n   = replace_na(disclosed_n, 0L)
  )

web_vacancies <- aztu_jobs %>%
  arrange(desc(is_intern_junior), desc(posted_date), desc(has_salary)) %>%
  transmute(
    title            = title,
    company          = company,
    primary_faculty  = primary_faculty,
    is_intern_junior = is_intern_junior,
    has_salary       = has_salary,
    salary_text      = salary_text,
    salary_mid       = round(salary_mid),
    market_benchmark = market_benchmark,
    badges           = badges,
    city             = city,
    source           = source,
    posted_date      = replace_na(as.character(posted_date), ""),
    deadline         = replace_na(as.character(deadline), ""),
    url              = url
  )

radar_payload <- list(
  meta = list(
    updated_at      = format(with_tz(Sys.time(), "Asia/Baku"), "%d.%m.%Y"),
    total_raw       = as.integer(total_raw_rows),
    total_unique    = nrow(master_jobs),
    total_aztu      = nrow(aztu_jobs),
    total_intern    = sum(aztu_jobs$is_intern_junior, na.rm = TRUE),
    total_disclosed = sum(aztu_jobs$has_salary, na.rm = TRUE),
    overall_median  = round(median(aztu_jobs$salary_mid, na.rm = TRUE))
  ),
  faculty_stats = web_faculty_stats,
  vacancies     = web_vacancies
)

json_txt <- toJSON(radar_payload, auto_unbox = TRUE, dataframe = "rows", na = "null")
writeLines(paste0("window.AZTU_RADAR_DATA = ", json_txt, ";"), "radar_data.js", useBytes = TRUE)
cat("Updated radar_data.js successfully!\n")

# ==============================================================================
# 6. PERMANENT LONGITUDINAL ARCHIVE (aztu_archive.csv — APPENDS & UPDATES)
# ==============================================================================

current_archive_rows <- aztu_jobs %>%
  transmute(
    first_seen       = TODAY_BAKU,
    last_seen        = TODAY_BAKU,
    dedup_key        = as.character(dedup_key),
    source           = as.character(source),
    source_id        = as.character(source_id),
    posted_date      = as.Date(posted_date),
    deadline         = as.character(deadline),
    primary_faculty  = as.character(primary_faculty),
    faculties        = as.character(faculties),
    is_intern_junior = as.logical(is_intern_junior),
    title            = as.character(title),
    company          = as.character(company),
    city             = as.character(city),
    experience       = as.character(experience),
    salary_min       = as.numeric(salary_min),
    salary_max       = as.numeric(salary_max),
    salary_mid       = round(as.numeric(salary_mid)),
    salary_text      = as.character(salary_text),
    has_salary       = as.logical(has_salary),
    badges           = as.character(badges),
    url              = as.character(url)
  )

archive_col_types <- cols(
  first_seen       = col_date(),
  last_seen        = col_date(),
  dedup_key        = col_character(),
  source           = col_character(),
  source_id        = col_character(),
  posted_date      = col_date(),
  deadline         = col_character(),
  primary_faculty  = col_character(),
  faculties        = col_character(),
  is_intern_junior = col_logical(),
  title            = col_character(),
  company          = col_character(),
  city             = col_character(),
  experience       = col_character(),
  salary_min       = col_double(),
  salary_max       = col_double(),
  salary_mid       = col_double(),
  salary_text      = col_character(),
  has_salary       = col_logical(),
  badges           = col_character(),
  url              = col_character()
)

if (file.exists(ARCHIVE_FILE)) {
  existing_archive <- read_csv(ARCHIVE_FILE, col_types = archive_col_types) %>%
    mutate(
      # Update last_seen for vacancies still active today while preserving first_seen & rich metadata
      last_seen = if_else(dedup_key %in% current_archive_rows$dedup_key, TODAY_BAKU, last_seen)
    )

  new_archive_rows <- current_archive_rows %>%
    anti_join(existing_archive, by = "dedup_key")

  updated_archive <- bind_rows(existing_archive, new_archive_rows) %>%
    distinct(dedup_key, .keep_all = TRUE) %>%
    arrange(desc(first_seen), desc(last_seen))

  cat("Archive updated: +", nrow(new_archive_rows), "new rows (total archived:", nrow(updated_archive), ")\n")
} else {
  updated_archive <- current_archive_rows %>%
    arrange(desc(first_seen), desc(posted_date))
  cat("Created new aztu_archive.csv with", nrow(updated_archive), "vacancies.\n")
}

write_excel_csv(updated_archive, ARCHIVE_FILE)

# ==============================================================================
# 7. DELIVER BRAND-NEW VACANCIES TO TELEGRAM & UPDATE MEMORY
# ==============================================================================

if (file.exists(HISTORY_FILE)) {
  posted_history <- read_csv(
    HISTORY_FILE,
    col_types = cols(dedup_key = col_character(), first_seen = col_date())
  )
} else {
  posted_history <- tibble(dedup_key = character(), first_seen = as.Date(character()))
}

new_jobs <- aztu_jobs %>%
  anti_join(posted_history, by = "dedup_key") %>%
  mutate(
    target_topic = if_else(is_intern_junior, "Təcrübə Proqramları & Junior", primary_faculty),
    topic_id     = unname(TOPIC_MAP[target_topic])
  ) %>%
  filter(!is.na(topic_id)) %>%
  arrange(desc(posted_date), desc(has_salary))

cat("Unseen new AzTU vacancies for Telegram:", nrow(new_jobs), "\n")

build_card <- function(row) {
  header_badge <- if (isTRUE(row$is_intern_junior)) {
    "🟢 <b>TƏCRÜBƏ / JUNIOR</b>"
  } else {
    "💼 <b>VAKANSİYA</b>"
  }

  salary_line <- if (row$salary_text != "Razılaşma yolu ilə") {
    paste0("💰 <b>Əməkhaqqı:</b> ", escape_html(row$salary_text))
  } else {
    paste0(
      "💰 <b>Əməkhaqqı:</b> Razılaşma yolu ilə\n",
      "📊 <i>", escape_html(row$market_benchmark), "</i>"
    )
  }

  skills_line <- if (!is.na(row$badges) && nzchar(trimws(row$badges))) {
    tags <- str_split(row$badges, ",\\s*")[[1]]
    paste0("🛠 <b>Bacarıqlar:</b> ", paste0("<code>", escape_html(tags), "</code>", collapse = " "))
  } else {
    NA_character_
  }

  meta_parts <- c(
    paste0("📍 ", escape_html(row$city)),
    paste0("Mənbə: ", escape_html(row$source)),
    if (!is.na(row$deadline) && nzchar(trimws(row$deadline))) paste0("Son tarix: ", escape_html(row$deadline))
  )

  lines <- c(
    paste0(header_badge, " | <b>", escape_html(row$title), "</b>"),
    "",
    paste0("🏢 <b>Şirkət:</b> ", escape_html(row$company)),
    paste0("🎓 <b>İstiqamət:</b> ", escape_html(row$primary_faculty)),
    salary_line,
    skills_line,
    paste(meta_parts, collapse = " | "),
    "",
    paste0("👉 <a href=\"", row$url, "\">Vakansiyaya keçid və müraciət</a>")
  )

  paste(lines[!is.na(lines)], collapse = "\n")
}

send_telegram_card <- function(chat_id, topic_id, html_text) {
  url <- paste0("https://api.telegram.org/bot", BOT_TOKEN, "/sendMessage")
  resp <- request(url) %>%
    req_body_json(list(
      chat_id                  = chat_id,
      message_thread_id        = as.integer(topic_id),
      text                     = html_text,
      parse_mode               = "HTML",
      disable_web_page_preview = TRUE
    ), auto_unbox = TRUE) %>%
    req_timeout(15) %>%
    req_error(is_error = function(r) FALSE) %>%
    req_perform()

  if (resp_status(resp) == 200) return(TRUE)
  cat("  [TG ERROR] HTTP", resp_status(resp), "-", resp_body_string(resp), "\n")
  FALSE
}

if (ENABLE_TELEGRAM && nrow(new_jobs) > 0) {
  to_send <- new_jobs %>%
    group_by(target_topic) %>%
    slice_head(n = MAX_POSTS_PER_TOPIC) %>%
    ungroup()

  cat("Posting", nrow(to_send), "cards to Telegram (cap:", MAX_POSTS_PER_TOPIC, "per topic)...\n")

  sent_ok <- 0L
  for (i in seq_len(nrow(to_send))) {
    row <- to_send[i, ]
    if (send_telegram_card(CHAT_ID, row$topic_id, build_card(row))) {
      sent_ok <- sent_ok + 1L
      cat(sprintf("  [%d/%d] Sent -> %s | %s\n", i, nrow(to_send), row$target_topic, row$title))
    }
    Sys.sleep(3.5)
  }
  cat("Telegram delivery finished:", sent_ok, "cards posted.\n")
} else if (!ENABLE_TELEGRAM) {
  cat("TELEGRAM_BOT_TOKEN not set -> skipping Telegram delivery (web & archive still updated).\n")
}

# Always ensure posted_history.csv exists and records all seen vacancies
if (nrow(new_jobs) > 0 || !file.exists(HISTORY_FILE)) {
  updated_history <- bind_rows(
    posted_history,
    tibble(dedup_key = new_jobs$dedup_key, first_seen = TODAY_BAKU)
  ) %>%
    distinct(dedup_key, .keep_all = TRUE)

  write_excel_csv(updated_history, HISTORY_FILE)
  cat("Updated posted_history.csv (total tracked:", nrow(updated_history), ")\n")
}

cat("\n=== AzTU Karyera Radarı pipeline completed cleanly! ===\n")
