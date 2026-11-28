# import the necessary functions
from trafilatura import extract, fetch_url

def main():
    # grab a HTML file to extract data from
    downloaded = fetch_url('https://www.onmanorama.com/news/kerala/2026/11/27/police-to-probe-allegation-that-tirur-doctor-prescribed-controversial-fairness-cream.html')
    # output main content and comments as plain text
    result = extract(downloaded)
    print(result)

if __name__ == "__main__":
    raise SystemExit(main())