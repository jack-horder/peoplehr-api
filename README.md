# PeopleHR API - Python

The beginnings of a Python API for the PeopleHR API. It's only just the starting building blocks at the moment but will be expanding the capabilities as required for my use cases.

If anyone wants to add functionality for the other endpoints then the pattern I used should be relatively easy to follow. Sorry the docs are kind of non-existent at the moment but I am mainly using httpx and asyncio for the HTTP requests, mixed with a rate limiter implementation that complies with the PeopleHR rate limit requirements.