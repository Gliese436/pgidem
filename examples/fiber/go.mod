module github.com/Gliese436/pgidem/examples/fiber

go 1.25.0

require (
	github.com/Gliese436/pgidem v0.0.0
	github.com/Gliese436/pgidem/fiberidem v0.0.0
	github.com/gofiber/fiber/v2 v2.52.6
	github.com/jackc/pgx/v5 v5.7.2
)

replace (
	github.com/Gliese436/pgidem => ../..
	github.com/Gliese436/pgidem/fiberidem => ../../fiberidem
)
