#!/usr/bin/env python3
import cluster


def gateway(port):
    return cluster.gateway(port, 'genesis',
                           ('caller', 'tree', 'gravity'),
                           ('app.js', 'style.css', 'scene.js', 'orbit.svg'),
                           ('run', 'pause', 'reset', 'step'))


if __name__ == '__main__':
    cluster.serve('Genesis', 8090, gateway)
