#!/usr/bin/env python3
import cluster


def gateway(port):
    return cluster.gateway(port, 'prism',
                           ('caller', 'camera', 'trace', 'film', 'mirror', 'vector', 'scalar'),
                           ('app.js', 'activity.js', 'style.css', 'prism.svg'),
                           ('run', 'pause', 'reset', 'probe', 'stop'))


if __name__ == '__main__':
    cluster.serve('Prism', 8092, gateway)
