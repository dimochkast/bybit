def main():
    scraper = WebScraper(
        delay=1.0,
        output_dir="/Users/dmitry/Downloads/scrap"
    )
    sites = [
        "https://example.com",
        "https://example.org"
    ]
    results = scraper.process_multiple_sites(sites)
    print("\nРезультаты обработки:")
    for result in results:
        if result["success"]:
            print(f"✓ {result['url']} -> {result['filepath']}")
        else:
            print(f"✗ {result['url']} (ошибка обработки)")


if __name__ == "__main__":
    main()