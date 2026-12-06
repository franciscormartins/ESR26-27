# Compila o relatório (LNCS). Precisa de pdflatex; a classe llncs.cls e o aliascnt.sty estão nesta pasta.
main.pdf: main.tex llncs.cls
	pdflatex -interaction=nonstopmode main.tex >/dev/null
	pdflatex -interaction=nonstopmode main.tex >/dev/null
	@pdfinfo main.pdf | grep Pages

clean:
	rm -f main.aux main.log main.out main.toc main.pdf
