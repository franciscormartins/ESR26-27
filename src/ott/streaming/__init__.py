"""Etapa 4 - transmissão de vídeo (UDP) sobre o overlay.

rtp.py     formato dos pacotes: cabeçalho do overlay (origem, fluxo) + RTP
server.py  MjpegFile e StreamSource (emite um fluxo); modo isolado por UDP
fragment.py fragmentação de imagens em vários pacotes, com paridade XOR
playout.py  PlayoutBuffer (instante de apresentação de cada imagem)
client.py  StreamReceiver (recebe, mede perdas/jitter) e janela Tkinter
"""
